#include "local_nvme.h"

#include <cloud/blockstore/libs/kikimr/components.h>
#include <cloud/blockstore/libs/kikimr/helpers.h>
#include <cloud/blockstore/libs/local_nvme/service.h>
#include <cloud/blockstore/libs/storage/api/local_nvme.h>

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/events.h>
#include <contrib/ydb/library/actors/core/hfunc.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/vector.h>
#include <util/string/builder.h>
#include <util/string/join.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;
using namespace NThreading;

namespace {

using TListDevicesResult = TResultOrError<TVector<NProto::TNVMeDevice>>;

////////////////////////////////////////////////////////////////////////////////

NProto::TError CheckAction(
    const NProto::TAction& action,
    const TVector<NProto::TNVMeDevice>& dirtyDevices)
{
    TVector<TString> blocking;
    for (const auto& device: dirtyDevices) {
        if (action.GetType() == NProto::TAction::REMOVE_HOST ||
            action.GetDevice() == device.GetSerialNumber())
        {
            blocking.push_back(device.GetSerialNumber());
        }
    }

    if (blocking.empty()) {
        return {};
    }

    return MakeError(
        E_TRY_AGAIN,
        TStringBuilder() << "local NVMe devices require cleanup: "
                         << JoinSeq(", ", blocking));
}

////////////////////////////////////////////////////////////////////////////////

class TLocalNVMeActor final: public TActor<TLocalNVMeActor>
{
private:
    const ILocalNVMeServicePtr LocalNVMeService;

public:
    explicit TLocalNVMeActor(ILocalNVMeServicePtr localNVMeService)
        : TActor(&TThis::StateWork)
        , LocalNVMeService(std::move(localNVMeService))
    {}

private:
    STFUNC(StateWork);

    void HandlePoisonPill(
        const TEvents::TEvPoisonPill::TPtr& ev,
        const TActorContext& ctx);

    void HandleLocalNVMeCmsAction(
        const TEvLocalNVMe::TEvLocalNVMeCmsActionRequest::TPtr& ev,
        const TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

void TLocalNVMeActor::HandleLocalNVMeCmsAction(
    const TEvLocalNVMe::TEvLocalNVMeCmsActionRequest::TPtr& ev,
    const TActorContext& ctx)
{
    // Reserved before the check, or they could be acquired right after it.
    TVector<TString> devicesToReserve;
    for (const auto& action: ev->Get()->Record.GetActions()) {
        if (action.GetType() == NProto::TAction::REMOVE_DEVICE &&
            !action.GetDryRun())
        {
            devicesToReserve.push_back(action.GetDevice());
        }
    }

    auto dirtyDevices =
        LocalNVMeService->ReserveNVMeDevices(std::move(devicesToReserve))
            .Apply(
                [service = LocalNVMeService](const auto& future)
                {
                    const auto& error = future.GetValue();
                    if (HasError(error)) {
                        return MakeFuture<TListDevicesResult>(error);
                    }
                    return service->ListDirtyNVMeDevices();
                });

    dirtyDevices.Subscribe(
        [actorSystem = ctx.ActorSystem(),
         replyFrom = ctx.SelfID,
         replyTo = ev->Sender,
         cookie = ev->Cookie,
         request = std::move(ev->Get()->Record)](const auto& future)
        {
            const auto& [devices, error] = future.GetValue();

            auto response =
                std::make_unique<TEvLocalNVMe::TEvLocalNVMeCmsActionResponse>(
                    error);

            if (!HasError(error)) {
                for (const auto& action: request.GetActions()) {
                    *response->Record.AddResults() =
                        CheckAction(action, devices);
                }
            }

            actorSystem->Send(new IEventHandle(
                replyTo,
                replyFrom,
                response.release(),
                0,   // flags
                cookie));
        });
}

void TLocalNVMeActor::HandlePoisonPill(
    const TEvents::TEvPoisonPill::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    Die(ctx);
}

STFUNC(TLocalNVMeActor::StateWork)
{
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvents::TEvPoisonPill, HandlePoisonPill);
        HFunc(
            TEvLocalNVMe::TEvLocalNVMeCmsActionRequest,
            HandleLocalNVMeCmsAction);

        default:
            HandleUnexpectedEvent(
                ev,
                TBlockStoreComponents::LOCAL_NVME,
                __PRETTY_FUNCTION__);
            break;
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IActorPtr CreateLocalNVMeActor(ILocalNVMeServicePtr localNVMeService)
{
    return std::make_unique<TLocalNVMeActor>(std::move(localNVMeService));
}

}   // namespace NCloud::NBlockStore::NStorage
