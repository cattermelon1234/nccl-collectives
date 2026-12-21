#pragma once
#include "rdma_cma.h"

ibv_mr* rdma_reg_msgs(rdma_cm_id*, void*, size_t);
int rdma_dereg_mr(ibv_mr*);
int rdma_post_recv(rdma_cm_id*, void*, void*, size_t, ibv_mr*);
int rdma_post_send(rdma_cm_id*, void*, void*, size_t, ibv_mr*, int);
