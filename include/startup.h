#pragma once

#include "socket.h"

struct CommunicationInfo {
    int worldSize;
    int rank;
    Socket prev;
    Socket next;
};

CommunicationInfo startup(int rank, int worldSize, const std::string& masterIP,
                          uint16_t masterPort, const std::string& localIP,
                          std::chrono::milliseconds timeout = std::chrono::seconds(5));
