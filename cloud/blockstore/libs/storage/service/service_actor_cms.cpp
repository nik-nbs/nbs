#include "service_actor.h"

#include <cloud/blockstore/libs/storage/api/disk_registry_proxy.h>
#include <cloud/blockstore/libs/storage/api/local_nvme.h>
#include <cloud/blockstore/libs/storage/core/probes.h>

#include <contrib/ydb/library/actors/core/actor_bootstrapped.h>
#include <contrib/ydb/library/actors/core/events.h>
#include <contrib/ydb/library/actors/core/hfunc.h>
#include <contrib/ydb/library/actors/core/interconnect.h>
#include <contrib/ydb/library/actors/core/log.h>
#include <contrib/ydb/library/actors/interconnect/interconnect.h>

#include <util/generic/algorithm.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>

#include <optional>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

LWTRACE_USING(BLOCKSTORE_STORAGE_PROVIDER);

namespace {

////////////////////////////////////////////////////////////////////////////////

// How long to wait for the NBS servers of the hosts from the request.
constexpr TDuration LocalNVMeTimeout = TDuration::Seconds(10);

// When the infrastructure should repeat the request.
constexpr TDuration CmsRetryTimeout = TDuration::Minutes(1);

////////////////////////////////////////////////////////////////////////////////

bool IsDeviceAction(const NProto::TAction& action)
{
    return action.GetType() == NProto::TAction::REMOVE_DEVICE ||
           action.GetType() == NProto::TAction::ADD_DEVICE;
}

// Local NVMe devices are identified by a serial number or a PCI address. Paths
// belong to the devices of the Disk Registry.
bool IsLocalNVMeAction(const NProto::TAction& action)
{
    if (!action.GetHost()) {
        return false;
    }

    if (IsDeviceAction(action)) {
        return action.GetDevice() && !action.GetDevice().StartsWith('/');
    }

    return action.GetType() == NProto::TAction::REMOVE_HOST;
}

// Hard rejections from the Disk Registry stand. E_NOT_FOUND is its answer
// for hosts and devices it doesn't manage, such as local NVMe.
bool CanOverride(const NProto::TError& error)
{
    return !HasError(error) || error.GetCode() == E_TRY_AGAIN ||
           error.GetCode() == E_NOT_FOUND;
}

void SetTryAgain(NProto::TActionResult& actionResult, TString reason)
{
    const auto& prevError = actionResult.GetResult();
    if (prevError.GetCode() == E_TRY_AGAIN && prevError.GetMessage()) {
        reason = TStringBuilder() << prevError.GetMessage() << "; " << reason;
    }

    *actionResult.MutableResult() = MakeError(E_TRY_AGAIN, std::move(reason));
    actionResult.SetTimeout(
        Max<ui32>(actionResult.GetTimeout(), CmsRetryTimeout.Seconds()));
}

////////////////////////////////////////////////////////////////////////////////

// Combines the answer of the Disk Registry with the answers of the NBS servers
// that run on the hosts from the request: only they know the state of their
// local NVMe devices.
class TCmsActionActor final: public TActorBootstrapped<TCmsActionActor>
{
private:
    struct THost
    {
        TString Name;

        // Indices of the actions in the request.
        TVector<int> Actions;

        // Nodes that haven't answered yet.
        ui32 PendingNodes = 0;

        // The host has an NBS server, but it can't check its devices.
        bool ServerUnavailable = false;

        std::optional<NProto::TLocalNVMeCmsActionResponse> Response;

        [[nodiscard]] bool IsDone() const
        {
            return Response || !PendingNodes;
        }
    };

    struct TNode
    {
        size_t HostIndex = 0;
        bool IsServer = false;
        bool Pending = true;
    };

    const TRequestInfoPtr RequestInfo;
    const NProto::TCmsActionRequest Request;

    NProto::TCmsActionResponse Response;

    TVector<THost> Hosts;

    // Index in this list is the cookie of the request to the node.
    TVector<TNode> Nodes;

public:
    TCmsActionActor(
        TRequestInfoPtr requestInfo,
        NProto::TCmsActionRequest request);

    void Bootstrap(const TActorContext& ctx);

private:
    void InitHosts();
    void SendRequests(
        const TActorContext& ctx,
        const TVector<TEvInterconnect::TNodeInfo>& nodes);

    void ReplyIfDone(const TActorContext& ctx);
    void HandleLocalNVMeResults();
    void HandleLocalNVMeResult(
        const THost& host,
        size_t resultIndex,
        NProto::TActionResult& actionResult) const;
    void ReplyAndDie(const TActorContext& ctx);

private:
    STFUNC(StateWaitDiskRegistry);
    STFUNC(StateWaitNodes);
    STFUNC(StateWaitLocalNVMe);

    void HandleDiskRegistryResponse(
        const TEvService::TEvCmsActionResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleNodesInfo(
        const TEvInterconnect::TEvNodesInfo::TPtr& ev,
        const TActorContext& ctx);

    void HandleNodesInfoTimeout(
        const TEvents::TEvWakeup::TPtr& ev,
        const TActorContext& ctx);

    void HandleLocalNVMeResponse(
        const TEvLocalNVMe::TEvLocalNVMeCmsActionResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleUndelivered(
        const TEvents::TEvUndelivered::TPtr& ev,
        const TActorContext& ctx);

    void HandleLocalNVMeTimeout(
        const TEvents::TEvWakeup::TPtr& ev,
        const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

TCmsActionActor::TCmsActionActor(
        TRequestInfoPtr requestInfo,
        NProto::TCmsActionRequest request)
    : RequestInfo(std::move(requestInfo))
    , Request(std::move(request))
{}

void TCmsActionActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWaitDiskRegistry);

    // The Disk Registry goes first, so the check is as fresh as possible.
    NCloud::Send(
        ctx,
        MakeDiskRegistryProxyServiceId(),
        std::make_unique<TEvService::TEvCmsActionRequest>(
            RequestInfo->CallContext,
            Request));
}

void TCmsActionActor::InitHosts()
{
    for (int i = 0; i != Request.GetActions().size(); ++i) {
        const auto& action = Request.GetActions(i);

        if (!IsLocalNVMeAction(action) ||
            !CanOverride(Response.GetActionResults(i).GetResult()))
        {
            continue;
        }

        auto* host = FindIfPtr(
            Hosts,
            [&](const auto& h)
            { return AsciiEqualsIgnoreCase(h.Name, action.GetHost()); });

        if (!host) {
            host = &Hosts.emplace_back();
            host->Name = action.GetHost();
        }

        host->Actions.push_back(i);
    }
}

void TCmsActionActor::SendRequests(
    const TActorContext& ctx,
    const TVector<TEvInterconnect::TNodeInfo>& nodes)
{
    // A host can have several nodes, e.g. an NBS server and a disk agent. The
    // server is recognized by its port, which is the same on all hosts.
    const auto* self = FindIfPtr(
        nodes,
        [&](const auto& node) { return node.NodeId == ctx.SelfID.NodeId(); });

    for (size_t i = 0; i != Hosts.size(); ++i) {
        auto& host = Hosts[i];

        for (const auto& node: nodes) {
            if (!AsciiEqualsIgnoreCase(node.Host, host.Name)) {
                continue;
            }

            auto request =
                std::make_unique<TEvLocalNVMe::TEvLocalNVMeCmsActionRequest>();
            for (int index: host.Actions) {
                *request->Record.AddActions() = Request.GetActions(index);
            }

            const ui64 cookie = Nodes.size();
            Nodes.push_back(
                {.HostIndex = i,
                 .IsServer = !self || self->Port == node.Port,
                 .Pending = true});
            ++host.PendingNodes;

            ctx.Send(
                MakeLocalNVMeServiceId(node.NodeId),
                request.release(),
                IEventHandle::FlagTrackDelivery,
                cookie);
        }
    }
}

void TCmsActionActor::ReplyIfDone(const TActorContext& ctx)
{
    if (AllOf(Hosts, [](const auto& host) { return host.IsDone(); })) {
        HandleLocalNVMeResults();
        ReplyAndDie(ctx);
    }
}

void TCmsActionActor::HandleLocalNVMeResults()
{
    for (const auto& host: Hosts) {
        for (size_t i = 0; i != host.Actions.size(); ++i) {
            HandleLocalNVMeResult(
                host,
                i,
                *Response.MutableActionResults(host.Actions[i]));
        }
    }
}

void TCmsActionActor::HandleLocalNVMeResult(
    const THost& host,
    size_t resultIndex,
    NProto::TActionResult& actionResult) const
{
    const auto& action = Request.GetActions(host.Actions[resultIndex]);
    const bool unknownToDiskRegistry =
        actionResult.GetResult().GetCode() == E_NOT_FOUND;

    if (!host.Response) {
        if (host.ServerUnavailable) {
            SetTryAgain(
                actionResult,
                "can't check local NVMe devices: NBS server is unavailable");
        } else if (IsDeviceAction(action) && unknownToDiskRegistry) {
            // Nobody knows the device, so nobody can tell that it's clean.
            SetTryAgain(
                actionResult,
                "can't check local NVMe device: no NBS server on the host");
        }
        // Otherwise the host has no NBS server, hence no local NVMe devices.
        return;
    }

    const auto& response = *host.Response;
    if (HasError(response.GetError()) ||
        resultIndex >= static_cast<size_t>(response.GetResults().size()))
    {
        SetTryAgain(
            actionResult,
            TStringBuilder() << "can't check local NVMe devices: "
                             << FormatError(response.GetError()));
        return;
    }

    const auto& result = response.GetResults(resultIndex);
    if (result.GetCode() == E_NOT_FOUND) {
        return;
    }

    if (HasError(result)) {
        SetTryAgain(
            actionResult,
            TStringBuilder() << "local NVMe: " << FormatError(result));
        return;
    }

    if (IsDeviceAction(action) && unknownToDiskRegistry) {
        *actionResult.MutableResult() = MakeError(S_OK);
    }
}

void TCmsActionActor::ReplyAndDie(const TActorContext& ctx)
{
    LOG_INFO_S(
        ctx,
        TBlockStoreComponents::SERVICE,
        "CMS action request: " << Request.ShortDebugString()
                               << ", response: "
                               << Response.ShortDebugString());

    NCloud::Reply(
        ctx,
        *RequestInfo,
        std::make_unique<TEvService::TEvCmsActionResponse>(
            std::move(Response)));

    Die(ctx);
}

////////////////////////////////////////////////////////////////////////////////

void TCmsActionActor::HandleDiskRegistryResponse(
    const TEvService::TEvCmsActionResponse::TPtr& ev,
    const TActorContext& ctx)
{
    Response = std::move(ev->Get()->Record);

    if (HasError(Response.GetError())) {
        // The infrastructure repeats the whole request.
        ReplyAndDie(ctx);
        return;
    }

    while (Response.ActionResultsSize() < Request.ActionsSize()) {
        Response.AddActionResults();
    }

    InitHosts();

    if (Hosts.empty()) {
        ReplyAndDie(ctx);
        return;
    }

    Become(&TThis::StateWaitNodes);

    ctx.Send(
        GetNameserviceActorId(),
        new TEvInterconnect::TEvListNodes(
            false));   // SubscribeToStaticNodeChanges

    ctx.Schedule(LocalNVMeTimeout, new TEvents::TEvWakeup());
}

void TCmsActionActor::HandleNodesInfo(
    const TEvInterconnect::TEvNodesInfo::TPtr& ev,
    const TActorContext& ctx)
{
    Become(&TThis::StateWaitLocalNVMe);

    SendRequests(ctx, ev->Get()->Nodes);
    ReplyIfDone(ctx);
}

void TCmsActionActor::HandleNodesInfoTimeout(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    LOG_WARN(
        ctx,
        TBlockStoreComponents::SERVICE,
        "CMS action: the list of nodes is unavailable");

    for (auto& host: Hosts) {
        host.ServerUnavailable = true;
    }

    ReplyIfDone(ctx);
}

void TCmsActionActor::HandleLocalNVMeResponse(
    const TEvLocalNVMe::TEvLocalNVMeCmsActionResponse::TPtr& ev,
    const TActorContext& ctx)
{
    Y_ABORT_UNLESS(ev->Cookie < Nodes.size());

    auto& node = Nodes[ev->Cookie];
    if (!node.Pending) {
        return;
    }
    node.Pending = false;

    auto& host = Hosts[node.HostIndex];
    --host.PendingNodes;
    if (!host.Response) {
        host.Response = std::move(ev->Get()->Record);
    }

    ReplyIfDone(ctx);
}

void TCmsActionActor::HandleUndelivered(
    const TEvents::TEvUndelivered::TPtr& ev,
    const TActorContext& ctx)
{
    Y_ABORT_UNLESS(ev->Cookie < Nodes.size());

    // A server that is alive but has no local NVMe service is too old to check
    // its devices, so the reason doesn't matter.

    auto& node = Nodes[ev->Cookie];
    if (!node.Pending) {
        return;
    }
    node.Pending = false;

    auto& host = Hosts[node.HostIndex];
    --host.PendingNodes;
    if (node.IsServer) {
        host.ServerUnavailable = true;
    }

    ReplyIfDone(ctx);
}

void TCmsActionActor::HandleLocalNVMeTimeout(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    for (auto& node: Nodes) {
        if (!node.Pending) {
            continue;
        }
        node.Pending = false;

        auto& host = Hosts[node.HostIndex];
        --host.PendingNodes;
        if (node.IsServer) {
            host.ServerUnavailable = true;
        }
    }

    ReplyIfDone(ctx);
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TCmsActionActor::StateWaitDiskRegistry)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvService::TEvCmsActionResponse, HandleDiskRegistryResponse);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::SERVICE,
                __PRETTY_FUNCTION__);
            break;
    }
}

STFUNC(TCmsActionActor::StateWaitNodes)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvInterconnect::TEvNodesInfo, HandleNodesInfo);
        HFunc(TEvents::TEvWakeup, HandleNodesInfoTimeout);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::SERVICE,
                __PRETTY_FUNCTION__);
            break;
    }
}

STFUNC(TCmsActionActor::StateWaitLocalNVMe)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(
            TEvLocalNVMe::TEvLocalNVMeCmsActionResponse,
            HandleLocalNVMeResponse);
        HFunc(TEvents::TEvUndelivered, HandleUndelivered);
        HFunc(TEvents::TEvWakeup, HandleLocalNVMeTimeout);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::SERVICE,
                __PRETTY_FUNCTION__);
            break;
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void TServiceActor::HandleCmsAction(
    const TEvService::TEvCmsActionRequest::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    LWTRACK(
        RequestReceived_Service,
        msg->CallContext->LWOrbit,
        TEvService::TCmsActionMethod::Name,
        msg->CallContext->RequestId);

    if (!Config->GetLocalNVMeCmsActionsEnabled() ||
        !AnyOf(msg->Record.GetActions(), IsLocalNVMeAction))
    {
        ctx.Send(ev->Forward(MakeDiskRegistryProxyServiceId()));
        return;
    }

    NCloud::Register<TCmsActionActor>(
        ctx,
        CreateRequestInfo(ev->Sender, ev->Cookie, msg->CallContext),
        std::move(msg->Record));
}

}   // namespace NCloud::NBlockStore::NStorage
