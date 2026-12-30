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

constexpr TDuration LocalNVMeTimeout = TDuration::Seconds(10);

// Returned to the infrastructure with E_TRY_AGAIN.
constexpr TDuration CmsRetryTimeout = TDuration::Minutes(1);

////////////////////////////////////////////////////////////////////////////////

// Local NVMe devices are identified by serial numbers, Disk Registry ones by
// paths.
bool IsLocalNVMeAction(const NProto::TAction& action)
{
    switch (action.GetType()) {
        case NProto::TAction::REMOVE_HOST:
            return true;
        case NProto::TAction::REMOVE_DEVICE:
            return action.GetDevice() && !action.GetDevice().StartsWith('/');
        default:
            return false;
    }
}

// E_NOT_FOUND is the answer of the Disk Registry for hosts and devices it
// doesn't manage, such as local NVMe.
bool CanOverride(const NProto::TError& error)
{
    return !HasError(error) || error.GetCode() == E_TRY_AGAIN ||
           error.GetCode() == E_NOT_FOUND;
}

void SetTryAgain(NProto::TActionResult& actionResult, TString reason)
{
    const auto& prevError = actionResult.GetResult();
    if (prevError.GetCode() == E_TRY_AGAIN) {
        reason = TStringBuilder() << prevError.GetMessage() << "; " << reason;
    }

    *actionResult.MutableResult() = MakeError(E_TRY_AGAIN, std::move(reason));
    actionResult.SetTimeout(
        Max<ui32>(actionResult.GetTimeout(), CmsRetryTimeout.Seconds()));
}

////////////////////////////////////////////////////////////////////////////////

// Combines the answers of the Disk Registry and of the NBS servers on the hosts
// from the request: only they know the state of their local NVMe devices.
class TCmsActionActor final: public TActorBootstrapped<TCmsActionActor>
{
private:
    struct THost
    {
        TString Name;

        // Indices of the actions in the request.
        TVector<int> Actions;

        // False if there is none or its registration has expired.
        bool HasServer = true;

        ui32 PendingRequests = 0;
        std::optional<NProto::TLocalNVMeCmsActionResponse> Response;
    };

    const TRequestInfoPtr RequestInfo;
    const NProto::TCmsActionRequest Request;

    NProto::TCmsActionResponse Response;

    // The index is the cookie of the request to the host.
    TVector<THost> Hosts;

public:
    TCmsActionActor(
        TRequestInfoPtr requestInfo,
        NProto::TCmsActionRequest request);

    void Bootstrap(const TActorContext& ctx);

private:
    void InitHosts();
    void ReplyIfDone(const TActorContext& ctx);
    void ReplyAndDie(const TActorContext& ctx);

private:
    STFUNC(StateWork);

    void HandleDiskRegistryResponse(
        const TEvService::TEvCmsActionResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleNodesInfo(
        const TEvInterconnect::TEvNodesInfo::TPtr& ev,
        const TActorContext& ctx);

    void HandleLocalNVMeResponse(
        const TEvLocalNVMe::TEvLocalNVMeCmsActionResponse::TPtr& ev,
        const TActorContext& ctx);

    void HandleUndelivered(
        const TEvents::TEvUndelivered::TPtr& ev,
        const TActorContext& ctx);

    void HandleTimeout(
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
    Become(&TThis::StateWork);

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

void TCmsActionActor::ReplyIfDone(const TActorContext& ctx)
{
    const bool done = AllOf(
        Hosts,
        [](const auto& host) { return host.Response || !host.PendingRequests; });

    if (done) {
        ReplyAndDie(ctx);
    }
}

void TCmsActionActor::ReplyAndDie(const TActorContext& ctx)
{
    for (const auto& host: Hosts) {
        for (size_t i = 0; i != host.Actions.size(); ++i) {
            const auto& action = Request.GetActions(host.Actions[i]);

            // Some hosts have no NBS server, e.g. those with a disk agent only.
            if (!host.HasServer &&
                action.GetType() == NProto::TAction::REMOVE_HOST)
            {
                continue;
            }

            NProto::TError error = MakeError(
                E_REJECTED,
                TStringBuilder()
                    << "can't check local NVMe devices: NBS server is "
                    << (host.HasServer ? "unavailable" : "not registered"));

            if (host.Response) {
                error = HasError(host.Response->GetError())
                            ? host.Response->GetError()
                            : host.Response->GetResults(i);
            }

            if (HasError(error)) {
                SetTryAgain(
                    *Response.MutableActionResults(host.Actions[i]),
                    error.GetMessage());
            }
        }
    }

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

    ctx.Send(
        GetNameserviceActorId(),
        new TEvInterconnect::TEvListNodes(
            false));   // subscribeToStaticNodeChanges

    ctx.Schedule(LocalNVMeTimeout, new TEvents::TEvWakeup());
}

void TCmsActionActor::HandleNodesInfo(
    const TEvInterconnect::TEvNodesInfo::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* self = ev->Get()->GetNodeInfo(ctx.SelfID.NodeId());
    if (!self) {
        // The registration of this node has expired.
        ReplyAndDie(ctx);
        return;
    }

    for (size_t i = 0; i != Hosts.size(); ++i) {
        auto& host = Hosts[i];
        host.HasServer = false;

        for (const auto& node: ev->Get()->Nodes) {
            // The port tells NBS servers from other nodes, e.g. disk agents.
            if (node.Port != self->Port ||
                !AsciiEqualsIgnoreCase(node.Host, host.Name))
            {
                continue;
            }

            host.HasServer = true;
            ++host.PendingRequests;

            auto request =
                std::make_unique<TEvLocalNVMe::TEvLocalNVMeCmsActionRequest>();
            for (int index: host.Actions) {
                *request->Record.AddActions() = Request.GetActions(index);
            }

            ctx.Send(
                MakeLocalNVMeServiceId(node.NodeId),
                request.release(),
                IEventHandle::FlagTrackDelivery,
                i);   // cookie
        }
    }

    ReplyIfDone(ctx);
}

void TCmsActionActor::HandleLocalNVMeResponse(
    const TEvLocalNVMe::TEvLocalNVMeCmsActionResponse::TPtr& ev,
    const TActorContext& ctx)
{
    auto& host = Hosts[ev->Cookie];
    --host.PendingRequests;
    host.Response = std::move(ev->Get()->Record);

    ReplyIfDone(ctx);
}

void TCmsActionActor::HandleUndelivered(
    const TEvents::TEvUndelivered::TPtr& ev,
    const TActorContext& ctx)
{
    --Hosts[ev->Cookie].PendingRequests;

    ReplyIfDone(ctx);
}

void TCmsActionActor::HandleTimeout(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);

    ReplyAndDie(ctx);
}

////////////////////////////////////////////////////////////////////////////////

STFUNC(TCmsActionActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvService::TEvCmsActionResponse, HandleDiskRegistryResponse);
        HFunc(TEvInterconnect::TEvNodesInfo, HandleNodesInfo);
        HFunc(
            TEvLocalNVMe::TEvLocalNVMeCmsActionResponse,
            HandleLocalNVMeResponse);
        HFunc(TEvents::TEvUndelivered, HandleUndelivered);
        HFunc(TEvents::TEvWakeup, HandleTimeout);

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
