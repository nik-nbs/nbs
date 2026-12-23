#pragma once

#include "public.h"

#include <cloud/blockstore/libs/local_nvme/protos/local_nvme.pb.h>
#include <cloud/blockstore/libs/nvme/public.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/startable.h>
#include <cloud/storage/core/libs/coroutine/public.h>
#include <cloud/storage/core/libs/diagnostics/public.h>

#include <library/cpp/threading/future/fwd.h>

#include <util/generic/fwd.h>

namespace NCloud::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

struct ILocalNVMeService: public IStartable
{
    [[nodiscard]] virtual auto ListNVMeDevices() -> NThreading::TFuture<
        TResultOrError<TVector<NProto::TNVMeDevice>>> = 0;

    [[nodiscard]] virtual auto AcquireNVMeDevice(
        const TString& serialNumber,
        const TString& idempotenceId)
        -> NThreading::TFuture<TResultOrError<NProto::TNVMeDevice>> = 0;

    [[nodiscard]] virtual auto ReleaseNVMeDevice(
        const TString& serialNumber,
        const TString& idempotenceId)
        -> NThreading::TFuture<NProto::TError> = 0;

    // Devices that may still hold client data: acquired ones (including those
    // whose sanitize failed) and ones with an Acquire or Release in progress.
    // Written-off devices are not included.
    [[nodiscard]] virtual auto ListDirtyNVMeDevices() -> NThreading::TFuture<
        TResultOrError<TVector<NProto::TNVMeDevice>>> = 0;

    // Reserves the device for maintenance: it can't be acquired until
    // FinishNVMeDeviceMaintenance() is called. `device` is a serial number or a
    // PCI address. Returns
    //  S_OK         the device is clean and can be taken away;
    //  E_TRY_AGAIN  the device is reserved, but still requires cleanup;
    //  E_NOT_FOUND  there is no such device.
    // With `dryRun` only checks the device.
    [[nodiscard]] virtual auto StartNVMeDeviceMaintenance(
        const TString& device,
        bool dryRun) -> NThreading::TFuture<NProto::TError> = 0;

    // Returns the device to service. A written-off device requires cleanup
    // again.
    [[nodiscard]] virtual auto FinishNVMeDeviceMaintenance(
        const TString& device) -> NThreading::TFuture<NProto::TError> = 0;

    // Lets a device that can't be sanitized (e.g. a dead one) be taken away
    // with client data on it. Also reserves the device for maintenance.
    [[nodiscard]] virtual auto WriteOffNVMeDevice(const TString& serialNumber)
        -> NThreading::TFuture<NProto::TError> = 0;
};

////////////////////////////////////////////////////////////////////////////////

ILocalNVMeServicePtr CreateLocalNVMeServiceStub();

ILocalNVMeServicePtr CreateLocalNVMeService(
    TLocalNVMeConfigPtr config,
    ILoggingServicePtr logging,
    IMonitoringServicePtr monitoring,
    ILocalNVMeDeviceProviderPtr deviceProvider,
    NNvme::INvmeManagerPtr nvmeManager,
    TExecutorPtr executor,
    ITaskQueuePtr backgroundExecutor);

}   // namespace NCloud::NBlockStore
