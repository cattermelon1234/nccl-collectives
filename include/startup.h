#pragma once

#include "socket.h"

struct CommunicationInfo {
    int worldSize;
    int rank;
    Socket prev;
    Socket next;
};

class Transport;

// Non-owning ring endpoints. Keep both transports alive throughout collectives.
// Native RDMA endpoints can be supplied without changing the socket startup API.
struct TransportCommunicationInfo {
    int worldSize;
    int rank;
    Transport& prev;
    Transport& next;
};

CommunicationInfo startup(int rank, int worldSize, const std::string& masterIP,
                          uint16_t masterPort, const std::string& localIP,
                          std::chrono::milliseconds timeout = std::chrono::seconds(5));
