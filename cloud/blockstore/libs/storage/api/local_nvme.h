#pragma once

#include "public.h"

#include <cloud/blockstore/libs/kikimr/components.h>
#include <cloud/blockstore/libs/kikimr/events.h>
#include <cloud/blockstore/libs/storage/protos/local_nvme_events.pb.h>

#include <contrib/ydb/library/actors/core/actorid.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

#define BLOCKSTORE_LOCAL_NVME_REQUESTS(xxx, ...)                               \
    xxx(LocalNVMeCmsAction,     __VA_ARGS__)                                   \
// BLOCKSTORE_LOCAL_NVME_REQUESTS

////////////////////////////////////////////////////////////////////////////////

struct TEvLocalNVMe
{
    // These events are sent between nodes: don't change their ids.
    enum EEvents
    {
        EvBegin = TBlockStoreEvents::LOCAL_NVME_START,

        EvLocalNVMeCmsActionRequest = EvBegin + 1,
        EvLocalNVMeCmsActionResponse = EvBegin + 2,

        EvEnd
    };

    static_assert(
        EvEnd < static_cast<int>(TBlockStoreEvents::LOCAL_NVME_END),
        "EvEnd expected to be < TBlockStoreEvents::LOCAL_NVME_END");

    BLOCKSTORE_LOCAL_NVME_REQUESTS(BLOCKSTORE_DECLARE_PROTO_EVENTS)
};

////////////////////////////////////////////////////////////////////////////////

NActors::TActorId MakeLocalNVMeServiceId(ui32 nodeId);

}   // namespace NCloud::NBlockStore::NStorage
