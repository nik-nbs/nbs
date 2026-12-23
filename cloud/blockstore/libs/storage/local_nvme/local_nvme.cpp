#include "local_nvme.h"

#include <cloud/blockstore/libs/kikimr/components.h>
#include <cloud/blockstore/libs/kikimr/helpers.h>
#include <cloud/blockstore/libs/local_nvme/service.h>
#include <cloud/blockstore/libs/storage/api/local_nvme.h>

#include <contrib/ydb/library/actors/core/actor.h>
#include <contrib/ydb/library/actors/core/events.h>
#include <contrib/ydb/library/actors/core/hfunc.h>
#include <contrib/ydb/library/actors/core/log.h>

#include <library/cpp/threading/future/future.h>
#include <library/cpp/threading/future/wait/wait.h>

#include <util/generic/vector.h>
#include <util/string/builder.h>
#include <util/string/join.h>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;
using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

template <typename TResponse, typename TRequestPtr>
auto CreateReplier(const TActorContext& ctx, const TRequestPtr& ev)
{
    return [actorSystem = ctx.ActorSystem(),
            replyTo = ev->Sender,
            replyFrom = ctx.SelfID,
            cookie = ev->Cookie](std::unique_ptr<TResponse> response)
    {
        actorSystem->Send(new IEventHandle(
            replyTo,
            replyFrom,
            response.release(),
            0,   // flags
            cookie));
    };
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

    void HandleWriteOffNVMeDevice(
        const TEvLocalNVMe::TEvWriteOffNVMeDeviceRequest::TPtr& ev,
        const TActorContext& ctx);

    TFuture<NProto::TError> ExecuteAction(const NProto::TAction& action);
    TFuture<NProto::TError> CheckHost();
};

////////////////////////////////////////////////////////////////////////////////

TFuture<NProto::TError> TLocalNVMeActor::CheckHost()
{
    return LocalNVMeService->ListDirtyNVMeDevices().Apply(
        [](const auto& future) -> NProto::TError
        {
            const auto& result = future.GetValue();
            if (HasError(result)) {
                return result.GetError();
            }

            TVector<TString> serialNumbers;
            for (const auto& device: result.GetResult()) {
                serialNumbers.push_back(device.GetSerialNumber());
            }

            if (serialNumbers.empty()) {
                return {};
            }

            return MakeError(
                E_TRY_AGAIN,
                TStringBuilder() << "Devices require cleanup: "
                                 << JoinSeq(", ", serialNumbers));
        });
}

TFuture<NProto::TError> TLocalNVMeActor::ExecuteAction(
    const NProto::TAction& action)
{
    switch (action.GetType()) {
        case NProto::TAction::REMOVE_HOST:
            return CheckHost();

        case NProto::TAction::REMOVE_DEVICE:
            return LocalNVMeService->StartNVMeDeviceMaintenance(
                action.GetDevice(),
                action.GetDryRun());

        case NProto::TAction::ADD_DEVICE:
            if (action.GetDryRun()) {
                // Tells whether there is such a device; doesn't change it.
                return LocalNVMeService
                    ->StartNVMeDeviceMaintenance(
                        action.GetDevice(),
                        true)   // dryRun
                    .Apply(
                        [](const auto& future) -> NProto::TError
                        {
                            const auto& error = future.GetValue();
                            if (error.GetCode() == E_TRY_AGAIN) {
                                return {};
                            }
                            return error;
                        });
            }
            return LocalNVMeService->FinishNVMeDeviceMaintenance(
                action.GetDevice());

        default:
            return MakeFuture(MakeError(
                E_ARGUMENT,
                TStringBuilder() << "Unexpected action: "
                                 << static_cast<ui32>(action.GetType())));
    }
}

void TLocalNVMeActor::HandleLocalNVMeCmsAction(
    const TEvLocalNVMe::TEvLocalNVMeCmsActionRequest::TPtr& ev,
    const TActorContext& ctx)
{
    using TResponse = TEvLocalNVMe::TEvLocalNVMeCmsActionResponse;

    const auto& record = ev->Get()->Record;

    TVector<TFuture<NProto::TError>> futures;
    futures.reserve(record.ActionsSize());

    for (const auto& action: record.GetActions()) {
        LOG_INFO_S(
            ctx,
            TBlockStoreComponents::LOCAL_NVME,
            "CMS action: " << action.ShortDebugString());

        futures.push_back(ExecuteAction(action));
    }

    auto reply = CreateReplier<TResponse>(ctx, ev);

    WaitAll(futures).Subscribe(
        [futures, reply = std::move(reply)](const auto&)
        {
            auto response = std::make_unique<TResponse>();
            for (const auto& future: futures) {
                *response->Record.AddResults() = future.GetValue();
            }
            reply(std::move(response));
        });
}

void TLocalNVMeActor::HandleWriteOffNVMeDevice(
    const TEvLocalNVMe::TEvWriteOffNVMeDeviceRequest::TPtr& ev,
    const TActorContext& ctx)
{
    using TResponse = TEvLocalNVMe::TEvWriteOffNVMeDeviceResponse;

    const auto& serialNumber = ev->Get()->Record.GetSerialNumber();

    LOG_WARN_S(
        ctx,
        TBlockStoreComponents::LOCAL_NVME,
        "Write off NVMe device " << serialNumber.Quote());

    LocalNVMeService->WriteOffNVMeDevice(serialNumber)
        .Subscribe(
            [reply = CreateReplier<TResponse>(ctx, ev)](const auto& future)
            { reply(std::make_unique<TResponse>(future.GetValue())); });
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
        HFunc(
            TEvLocalNVMe::TEvWriteOffNVMeDeviceRequest,
            HandleWriteOffNVMeDevice);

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
