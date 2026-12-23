LIBRARY()

SRCS(
    local_nvme.cpp
)

PEERDIR(
    cloud/blockstore/libs/kikimr
    cloud/blockstore/libs/local_nvme
    cloud/blockstore/libs/storage/api
    cloud/blockstore/libs/storage/protos

    contrib/ydb/library/actors/core

    library/cpp/threading/future
)

END()
