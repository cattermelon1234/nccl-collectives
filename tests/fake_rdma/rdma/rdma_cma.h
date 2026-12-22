#pragma once

// A deliberately small test double, not an RDMA implementation or ABI shim.
// Only the fake regression target adds this directory to its include path.
#include <cstddef>
#include <cstdint>
#include <sys/socket.h>

struct ibv_qp;
struct ibv_pd;
struct ibv_cq;
struct ibv_srq;
namespace fake { struct Endpoint; }
// Complete so the transport can read rkey, as with real verbs.
struct ibv_mr { fake::Endpoint* owner; void* addr; size_t length; uint32_t rkey; bool remoteWrite; };
struct rdma_event_channel { int fd; };
enum ibv_qp_type { IBV_QPT_RC = 2 };
enum ibv_qp_state { IBV_QPS_ERR = 6 };
enum ibv_wc_status { IBV_WC_SUCCESS = 0, IBV_WC_LOC_LEN_ERR = 1, IBV_WC_WR_FLUSH_ERR = 5 };
enum ibv_wc_opcode { IBV_WC_SEND = 0, IBV_WC_RDMA_WRITE = 1, IBV_WC_RECV = 128 };
constexpr int IBV_SEND_SIGNALED = 2;
constexpr int IBV_QP_STATE = 1;
constexpr int IBV_QP_MIN_RNR_TIMER = 1 << 10;
constexpr int RDMA_PS_TCP = 0x106;
constexpr int RAI_PASSIVE = 1;

struct ibv_wc {
    uint64_t wr_id;
    ibv_wc_status status;
    ibv_wc_opcode opcode;
    uint32_t byte_len;
};
struct ibv_qp_cap {
    uint32_t max_send_wr, max_recv_wr, max_send_sge, max_recv_sge, max_inline_data;
};
struct ibv_qp_init_attr {
    void* qp_context;
    ibv_cq* send_cq;
    ibv_cq* recv_cq;
    ibv_srq* srq;
    ibv_qp_cap cap;
    ibv_qp_type qp_type;
    int sq_sig_all;
};
struct ibv_qp_attr { ibv_qp_state qp_state; uint8_t min_rnr_timer; };
struct rdma_cm_id {
    rdma_event_channel* channel;
    void* context;
    ibv_qp* qp;
    ibv_cq* send_cq;
    ibv_cq* recv_cq;
    ibv_srq* srq;
    ibv_pd* pd;
    ibv_qp_type qp_type;
};
struct rdma_addrinfo { int ai_flags, ai_port_space, ai_qp_type; };
struct rdma_conn_param {
    const void* private_data;
    uint8_t private_data_len, responder_resources, initiator_depth;
    uint8_t flow_control, retry_count, rnr_retry_count, srq;
    uint32_t qp_num;
};

int rdma_getaddrinfo(const char*, const char*, const rdma_addrinfo*, rdma_addrinfo**);
void rdma_freeaddrinfo(rdma_addrinfo*);
int rdma_create_ep(rdma_cm_id**, rdma_addrinfo*, ibv_pd*, ibv_qp_init_attr*);
void rdma_destroy_ep(rdma_cm_id*);
void rdma_destroy_qp(rdma_cm_id*);
int rdma_listen(rdma_cm_id*, int);
int rdma_get_request(rdma_cm_id*, rdma_cm_id**);
int rdma_accept(rdma_cm_id*, rdma_conn_param*);
int rdma_connect(rdma_cm_id*, rdma_conn_param*);
int rdma_disconnect(rdma_cm_id*);
int ibv_modify_qp(ibv_qp*, ibv_qp_attr*, int);
int ibv_poll_cq(ibv_cq*, int, ibv_wc*);
const char* ibv_wc_status_str(ibv_wc_status);
