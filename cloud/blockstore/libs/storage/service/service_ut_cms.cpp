#include "service_ut.h"

#include <cloud/blockstore/libs/local_nvme/service.h>
#include <cloud/blockstore/libs/storage/api/disk_registry_proxy.h>
#include <cloud/blockstore/libs/storage/api/local_nvme.h>

#include <library/cpp/threading/future/future.h>

#include <google/protobuf/util/json_util.h>

#include <atomic>
#include <functional>

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;
using namespace NThreading;

using namespace std::string_literals;

namespace {

////////////////////////////////////////////////////////////////////////////////

// All nodes of the test runtime have this host name.
const TString TestHost = "::1";

////////////////////////////////////////////////////////////////////////////////

struct TTestLocalNVMeService final: ILocalNVMeService
{
    TVector<TString> DirtyDevices;
    TMap<TString, NProto::TError> Devices;

    TVector<TString> Maintenance;
    TVector<TString> WrittenOff;
    std::atomic<ui32> Calls = 0;

    void Start() final
    {}

    void Stop() final
    {}

    [[nodiscard]] auto ListNVMeDevices()
        -> TFuture<TResultOrError<TVector<NProto::TNVMeDevice>>> final
    {
        return MakeFuture<TResultOrError<TVector<NProto::TNVMeDevice>>>(
            TVector<NProto::TNVMeDevice>{});
    }

    [[nodiscard]] auto AcquireNVMeDevice(
        const TString& serialNumber,
        const TString& idempotenceId)
        -> TFuture<TResultOrError<NProto::TNVMeDevice>> final
    {
        Y_UNUSED(serialNumber, idempotenceId);

        return MakeFuture<TResultOrError<NProto::TNVMeDevice>>(
            MakeError(E_NOT_IMPLEMENTED));
    }

    [[nodiscard]] auto ReleaseNVMeDevice(
        const TString& serialNumber,
        const TString& idempotenceId) -> TFuture<NProto::TError> final
    {
        Y_UNUSED(serialNumber, idempotenceId);

        return MakeFuture(MakeError(E_NOT_IMPLEMENTED));
    }

    [[nodiscard]] auto ListDirtyNVMeDevices()
        -> TFuture<TResultOrError<TVector<NProto::TNVMeDevice>>> final
    {
        ++Calls;

        TVector<NProto::TNVMeDevice> devices;
        for (const auto& serialNumber: DirtyDevices) {
            devices.emplace_back().SetSerialNumber(serialNumber);
        }
        return MakeFuture<TResultOrError<TVector<NProto::TNVMeDevice>>>(
            std::move(devices));
    }

    [[nodiscard]] auto StartNVMeDeviceMaintenance(
        const TString& device,
        bool dryRun) -> TFuture<NProto::TError> final
    {
        ++Calls;

        if (!dryRun) {
            Maintenance.push_back(device);
        }
        return MakeFuture(GetDeviceError(device));
    }

    [[nodiscard]] auto FinishNVMeDeviceMaintenance(const TString& device)
        -> TFuture<NProto::TError> final
    {
        ++Calls;

        Erase(Maintenance, device);
        return MakeFuture(
            Devices.contains(device) ? MakeError(S_OK)
                                     : MakeError(E_NOT_FOUND));
    }

    [[nodiscard]] auto WriteOffNVMeDevice(const TString& serialNumber)
        -> TFuture<NProto::TError> final
    {
        WrittenOff.push_back(serialNumber);
        return MakeFuture(GetDeviceError(serialNumber));
    }

    [[nodiscard]] auto GetDeviceError(const TString& device) const
        -> NProto::TError
    {
        const auto* error = Devices.FindPtr(device);
        return error ? *error : MakeError(E_NOT_FOUND);
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TFixture: public NUnitTest::TBaseFixture
{
    std::shared_ptr<TTestLocalNVMeService> LocalNVMe =
        std::make_shared<TTestLocalNVMeService>();

    // Behaves like the Disk Registry for hosts it doesn't know.
    std::function<NProto::TCmsActionResponse(const NProto::TCmsActionRequest&)>
        DiskRegistryHandler = [](const NProto::TCmsActionRequest& request)
    {
        NProto::TCmsActionResponse response;
        for (size_t i = 0; i != request.ActionsSize(); ++i) {
            *response.AddActionResults()->MutableResult() =
                MakeError(E_NOT_FOUND, "agent not found");
        }
        return response;
    };

    // Emulates an NBS server that doesn't answer.
    bool DropLocalNVMeRequests = false;

    // Emulates an NBS server without the local NVMe service.
    bool RejectLocalNVMeRequests = false;

    std::unique_ptr<TTestEnv> Env;
    ui32 NodeIdx = 0;

    void Init(bool enabled = true)
    {
        TTestEnvState state;
        state.LocalNVMeService = LocalNVMe;
        Env = std::make_unique<TTestEnv>(1, 1, 4, 1, std::move(state));

        NProto::TStorageServiceConfig config;
        config.SetLocalNVMeCmsActionsEnabled(enabled);
        NodeIdx = SetupTestEnv(*Env, std::move(config));

        Env->GetRuntime().SetEventFilter(
            [this](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event)
            { return FilterEvent(runtime, event); });
    }

    bool FilterEvent(
        TTestActorRuntimeBase& runtime,
        TAutoPtr<IEventHandle>& event)
    {
        auto reply = [&](IEventBase* response)
        {
            runtime.Send(
                new IEventHandle(
                    event->Sender,
                    event->Recipient,
                    response,
                    0,   // flags
                    event->Cookie),
                NodeIdx);
        };

        switch (event->GetTypeRewrite()) {
            case TEvService::EvCmsActionRequest: {
                if (event->Recipient != MakeDiskRegistryProxyServiceId()) {
                    return false;
                }

                const auto* msg = event->Get<TEvService::TEvCmsActionRequest>();
                reply(new TEvService::TEvCmsActionResponse(
                    DiskRegistryHandler(msg->Record)));
                return true;
            }

            case TEvLocalNVMe::EvLocalNVMeCmsActionRequest: {
                if (event->Recipient.NodeId() != runtime.GetNodeId(NodeIdx)) {
                    return false;
                }

                if (RejectLocalNVMeRequests) {
                    reply(new TEvents::TEvUndelivered(
                        TEvLocalNVMe::EvLocalNVMeCmsActionRequest,
                        TEvents::TEvUndelivered::ReasonActorUnknown));
                    return true;
                }
                return DropLocalNVMeRequests;
            }
        }

        return false;
    }

    static auto MakeAction(
        NProto::TAction::EType type,
        TString host,
        TString device = {},
        bool dryRun = false)
    {
        NProto::TAction action;
        action.SetType(type);
        action.SetHost(std::move(host));
        action.SetDevice(std::move(device));
        action.SetDryRun(dryRun);
        return action;
    }

    auto CmsAction(TVector<NProto::TAction> actions)
    {
        NProto::TCmsActionRequest request;
        for (auto& action: actions) {
            *request.AddActions() = std::move(action);
        }

        TString input;
        google::protobuf::util::MessageToJsonString(request, &input);

        TServiceClient service(Env->GetRuntime(), NodeIdx);
        service.SendExecuteActionRequest("cms", input);
        const auto response = service.RecvExecuteActionResponse();

        NProto::TCmsActionResponse result;
        UNIT_ASSERT(google::protobuf::util::JsonStringToMessage(
                        response->Record.GetOutput(),
                        &result)
                        .ok());
        return result;
    }

    // Checks the result of the only action.
    void CheckCmsAction(ui32 expectedCode, NProto::TAction action)
    {
        const TString description = action.ShortDebugString();
        const auto response = CmsAction({std::move(action)});

        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            response.GetError().GetCode(),
            description);
        UNIT_ASSERT_VALUES_EQUAL_C(
            1,
            response.ActionResultsSize(),
            description);

        const auto& result = response.GetActionResults(0);
        UNIT_ASSERT_VALUES_EQUAL_C(
            expectedCode,
            result.GetResult().GetCode(),
            description << " " << FormatError(result.GetResult()));
        UNIT_ASSERT_VALUES_EQUAL_C(
            expectedCode == E_TRY_AGAIN ? 60 : 0,
            result.GetTimeout(),
            description);
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TServiceCmsTest)
{
    Y_UNIT_TEST_F(ShouldNotCheckLocalNVMeByDefault, TFixture)
    {
        LocalNVMe->DirtyDevices = {"NVME_0"};
        Init(false);

        CheckCmsAction(
            E_NOT_FOUND,
            MakeAction(NProto::TAction::REMOVE_HOST, TestHost));
        UNIT_ASSERT_VALUES_EQUAL(0, LocalNVMe->Calls.load());
    }

    Y_UNIT_TEST_F(ShouldRejectRemoveHostWhileDevicesAreDirty, TFixture)
    {
        LocalNVMe->DirtyDevices = {"NVME_0", "NVME_2"};
        Init();

        const auto action = MakeAction(NProto::TAction::REMOVE_HOST, TestHost);

        const auto response = CmsAction({action, action});
        UNIT_ASSERT_VALUES_EQUAL(2, response.ActionResultsSize());
        for (const auto& result: response.GetActionResults()) {
            const auto& error = result.GetResult();
            UNIT_ASSERT_VALUES_EQUAL_C(
                E_TRY_AGAIN,
                error.GetCode(),
                FormatError(error));
            UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), "NVME_0");
            UNIT_ASSERT_STRING_CONTAINS(error.GetMessage(), "NVME_2");
            UNIT_ASSERT_VALUES_EQUAL(60, result.GetTimeout());
        }

        LocalNVMe->DirtyDevices.clear();
        CheckCmsAction(E_NOT_FOUND, action);
    }

    Y_UNIT_TEST_F(ShouldHandleDeviceActions, TFixture)
    {
        LocalNVMe->Devices = {
            {"CLEAN", MakeError(S_OK)},
            {"DIRTY", MakeError(E_TRY_AGAIN, "requires cleanup")},
            {"BROKEN", MakeError(E_REJECTED, "not ready")},
        };
        Init();

        const auto remove = NProto::TAction::REMOVE_DEVICE;
        const auto add = NProto::TAction::ADD_DEVICE;

        CheckCmsAction(E_TRY_AGAIN, MakeAction(remove, TestHost, "DIRTY", true));
        UNIT_ASSERT(LocalNVMe->Maintenance.empty());

        CheckCmsAction(E_TRY_AGAIN, MakeAction(remove, TestHost, "DIRTY"));
        CheckCmsAction(S_OK, MakeAction(remove, TestHost, "CLEAN"));
        CheckCmsAction(E_TRY_AGAIN, MakeAction(remove, TestHost, "BROKEN"));
        CheckCmsAction(E_NOT_FOUND, MakeAction(remove, TestHost, "UNKNOWN"));

        CheckCmsAction(S_OK, MakeAction(add, TestHost, "DIRTY", true));
        UNIT_ASSERT(IsIn(LocalNVMe->Maintenance, "DIRTY"s));
        CheckCmsAction(S_OK, MakeAction(add, TestHost, "DIRTY"));
        UNIT_ASSERT(!IsIn(LocalNVMe->Maintenance, "DIRTY"s));
        CheckCmsAction(E_NOT_FOUND, MakeAction(add, TestHost, "UNKNOWN"));

        // Paths belong to the Disk Registry.
        const ui32 calls = LocalNVMe->Calls;
        CheckCmsAction(E_NOT_FOUND, MakeAction(remove, TestHost, "/dev/DIRTY"));
        CheckCmsAction(E_NOT_FOUND, MakeAction(remove, TestHost));
        UNIT_ASSERT_VALUES_EQUAL(calls, LocalNVMe->Calls.load());
    }

    Y_UNIT_TEST_F(ShouldMergeWithDiskRegistryResults, TFixture)
    {
        LocalNVMe->DirtyDevices = {"NVME_0"};

        DiskRegistryHandler = [](const NProto::TCmsActionRequest& request)
        {
            UNIT_ASSERT_VALUES_EQUAL(4, request.ActionsSize());

            NProto::TCmsActionResponse response;
            response.AddActionResults();
            {
                auto& result = *response.AddActionResults();
                *result.MutableResult() =
                    MakeError(E_TRY_AGAIN, "have dependent disk");
                result.SetTimeout(3600);
                result.AddDependentDisks("vol0");
            }
            *response.AddActionResults()->MutableResult() =
                MakeError(E_INVALID_STATE, "invalid state transition");

            // No result for the last action.
            return response;
        };
        Init();

        const auto action = MakeAction(NProto::TAction::REMOVE_HOST, TestHost);
        const auto response = CmsAction({action, action, action, action});

        UNIT_ASSERT_VALUES_EQUAL(4, response.ActionResultsSize());

        const std::pair<ui32, ui32> expected[] = {
            {E_TRY_AGAIN, 60},
            {E_TRY_AGAIN, 3600},
            {E_INVALID_STATE, 0},
            {E_TRY_AGAIN, 60}};
        for (int i = 0; i != 4; ++i) {
            const auto& result = response.GetActionResults(i);
            UNIT_ASSERT_VALUES_EQUAL_C(
                expected[i].first,
                result.GetResult().GetCode(),
                "#" << i);
            UNIT_ASSERT_VALUES_EQUAL_C(
                expected[i].second,
                result.GetTimeout(),
                "#" << i);
        }

        const auto& merged = response.GetActionResults(1);
        const auto& message = merged.GetResult().GetMessage();
        UNIT_ASSERT_STRING_CONTAINS(message, "have dependent disk");
        UNIT_ASSERT_STRING_CONTAINS(message, "NVME_0");
        UNIT_ASSERT_VALUES_EQUAL(1, merged.DependentDisksSize());
    }

    Y_UNIT_TEST_F(ShouldKeepRequestLevelError, TFixture)
    {
        LocalNVMe->DirtyDevices = {"NVME_0"};
        DiskRegistryHandler = [](const auto&)
        {
            NProto::TCmsActionResponse response;
            *response.MutableError() = MakeError(E_REJECTED, "DR is down");
            return response;
        };
        Init();

        const auto response =
            CmsAction({MakeAction(NProto::TAction::REMOVE_HOST, TestHost)});
        UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response.GetError().GetCode());
        UNIT_ASSERT_VALUES_EQUAL(0, response.ActionResultsSize());
        UNIT_ASSERT_VALUES_EQUAL(0, LocalNVMe->Calls.load());
    }

    Y_UNIT_TEST_F(ShouldRejectRemoveWhenServerIsUnavailable, TFixture)
    {
        LocalNVMe->Devices = {{"CLEAN", MakeError(S_OK)}};
        Init();

        for (bool drop: {true, false}) {
            DropLocalNVMeRequests = drop;
            RejectLocalNVMeRequests = !drop;

            CheckCmsAction(
                E_TRY_AGAIN,
                MakeAction(NProto::TAction::REMOVE_HOST, TestHost));
            CheckCmsAction(
                E_TRY_AGAIN,
                MakeAction(NProto::TAction::REMOVE_DEVICE, TestHost, "CLEAN"));
        }
    }

    Y_UNIT_TEST_F(ShouldHandleHostsWithoutServer, TFixture)
    {
        LocalNVMe->DirtyDevices = {"NVME_0"};
        Init();

        // E.g. a host with a disk agent only.
        CheckCmsAction(
            E_NOT_FOUND,
            MakeAction(NProto::TAction::REMOVE_HOST, "other-host"));

        // Nobody can tell whether the device is clean.
        CheckCmsAction(
            E_TRY_AGAIN,
            MakeAction(NProto::TAction::REMOVE_DEVICE, "other-host", "NVME_0"));

        UNIT_ASSERT_VALUES_EQUAL(0, LocalNVMe->Calls.load());
    }

    Y_UNIT_TEST_F(ShouldWriteOffDevice, TFixture)
    {
        LocalNVMe->Devices = {{"NVME_0", MakeError(S_OK)}};
        Init();

        TServiceClient service(Env->GetRuntime(), NodeIdx);

        const std::pair<TString, ui32> cases[] = {
            {"", E_ARGUMENT},
            {R"({"SerialNumber":"UNKNOWN"})", E_NOT_FOUND},
            {R"({"SerialNumber":"NVME_0"})", S_OK}};
        for (const auto& [input, code]: cases) {
            service.SendExecuteActionRequest("WriteOffNVMeDevice", input);
            const auto response = service.RecvExecuteActionResponse();
            UNIT_ASSERT_VALUES_EQUAL_C(code, response->GetStatus(), input);
        }

        UNIT_ASSERT_VALUES_EQUAL(2, LocalNVMe->WrittenOff.size());
        UNIT_ASSERT_VALUES_EQUAL("NVME_0", LocalNVMe->WrittenOff.back());
    }
}

}   // namespace NCloud::NBlockStore::NStorage
