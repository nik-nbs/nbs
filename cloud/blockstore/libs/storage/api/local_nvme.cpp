#include "local_nvme.h"

namespace NCloud::NBlockStore::NStorage {

using namespace NActors;

////////////////////////////////////////////////////////////////////////////////

TActorId MakeLocalNVMeServiceId(ui32 nodeId)
{
    return TActorId(nodeId, "blk-locnvme");
}

}   // namespace NCloud::NBlockStore::NStorage
