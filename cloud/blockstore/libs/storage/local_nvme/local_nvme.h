#pragma once

#include <cloud/blockstore/libs/kikimr/public.h>
#include <cloud/blockstore/libs/local_nvme/public.h>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

// Gives other nodes access to the local NVMe devices of this host.
NActors::IActorPtr CreateLocalNVMeActor(ILocalNVMeServicePtr localNVMeService);

}   // namespace NCloud::NBlockStore::NStorage
