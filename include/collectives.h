#pragma once

#include "startup.h"

// Every rank must call collectives in the same order with identical counts.
// output holds worldSize * chunkSize floats, ordered by rank. Exact in-place
// use (input == output + rank * chunkSize) is supported; other overlap is not.
void allGather(const float* input, float* output, std::size_t chunkSize,
               CommunicationInfo& comm);

// In-place sum across ranks; count need not be divisible by worldSize.
void allReduce(float* data, std::size_t count, CommunicationInfo& comm);
