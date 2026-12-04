/*-------------------------------------------------------------------------
 *
 * rdma_cma_compat.h
 *      ABI-compatible fallback declarations for <rdma/rdma_cma.h>.
 *
 * BIG PICTURE
 * -----------
 * Many Linux systems ship runtime librdmacm.so.1 and libibverbs-dev without
 * installing the separate librdmacm-dev header package. Because our C library
 * loads librdmacm.so.1 dynamically via dlopen() rather than link-time -lrdmacm,
 * all we need at compile time are the frozen RDMACM_1.0 struct layouts and
 * enum values.
 *
 * When <rdma/rdma_cma.h> is installed on the build host, we include it
 * directly via __has_include. Otherwise we provide the exact Linux RDMACM_1.0
 * public ABI definitions from rdma-core.
 *
 * Note: We intentionally avoid including <rdma/rdma_user_cm.h> in the fallback
 * branch because that UAPI header defines `enum rdma_ucm_port_space` rather
 * than `enum rdma_port_space`, which would collide with the RDMA_PS_* enum
 * constants required by librdmacm's public API.
 *
 *-------------------------------------------------------------------------
 */
#ifndef VALKEY_RDMA_CMA_COMPAT_H
#define VALKEY_RDMA_CMA_COMPAT_H

#if defined(__has_include)
#if !__has_include(<infiniband/verbs.h>)
#error "zettuce-c requires RDMA development headers (<infiniband/verbs.h>) to compile from source. Install libibverbs-dev (Debian/Ubuntu) or rdma-core-devel (RHEL/AlmaLinux/Fedora), or use a prebuilt binary package."
#endif
#if __has_include(<rdma/rdma_cma.h>)
#include <rdma/rdma_cma.h>
#define VALKEY_HAVE_SYSTEM_RDMA_CMA_H 1
#endif
#endif

#ifndef VALKEY_HAVE_SYSTEM_RDMA_CMA_H

#include <infiniband/sa.h>
#include <infiniband/verbs.h>
#include <netinet/in.h>
#include <stdint.h>
#include <sys/socket.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Port space identifiers (IBTA Annex A11 service ID prefix). */
enum rdma_port_space {
    RDMA_PS_IPOIB = 0x0002,
    RDMA_PS_IB = 0x013F,
    RDMA_PS_TCP = 0x0106,
    RDMA_PS_UDP = 0x0111
};

/* Connection Manager event types delivered via rdma_get_cm_event(). */
enum rdma_cm_event_type {
    RDMA_CM_EVENT_ADDR_RESOLVED,
    RDMA_CM_EVENT_ADDR_ERROR,
    RDMA_CM_EVENT_ROUTE_RESOLVED,
    RDMA_CM_EVENT_ROUTE_ERROR,
    RDMA_CM_EVENT_CONNECT_REQUEST,
    RDMA_CM_EVENT_CONNECT_RESPONSE,
    RDMA_CM_EVENT_CONNECT_ERROR,
    RDMA_CM_EVENT_UNREACHABLE,
    RDMA_CM_EVENT_REJECTED,
    RDMA_CM_EVENT_ESTABLISHED,
    RDMA_CM_EVENT_DISCONNECTED,
    RDMA_CM_EVENT_DEVICE_REMOVAL,
    RDMA_CM_EVENT_MULTICAST_JOIN,
    RDMA_CM_EVENT_MULTICAST_ERROR,
    RDMA_CM_EVENT_ADDR_CHANGE,
    RDMA_CM_EVENT_TIMEWAIT_EXIT
};

struct rdma_ib_addr {
    union ibv_gid sgid;
    union ibv_gid dgid;
    __be16 pkey;
};

struct rdma_addr {
    union {
        struct sockaddr src_addr;
        struct sockaddr_in src_sin;
        struct sockaddr_in6 src_sin6;
        struct sockaddr_storage src_storage;
    };
    union {
        struct sockaddr dst_addr;
        struct sockaddr_in dst_sin;
        struct sockaddr_in6 dst_sin6;
        struct sockaddr_storage dst_storage;
    };
    union {
        struct rdma_ib_addr ibaddr;
    } addr;
};

struct rdma_route {
    struct rdma_addr addr;
    struct ibv_sa_path_rec *path_rec;
    int num_paths;
};

struct rdma_event_channel {
    int fd;
};

struct rdma_cm_event;

/*
 * Connection identifier allocated and owned by librdmacm.
 * Our library accesses verbs, channel, context, and qp directly at the top of
 * the structure, which are frozen by RDMACM_1.0 ABI.
 */
struct rdma_cm_id {
    struct ibv_context *verbs;
    struct rdma_event_channel *channel;
    void *context;
    struct ibv_qp *qp;
    struct rdma_route route;
    enum rdma_port_space ps;
    uint8_t port_num;
    struct ibv_srq *srq;
    struct ibv_cq *send_cq;
    struct ibv_cq *recv_cq;
    struct ibv_comp_channel *send_cq_channel;
    struct ibv_comp_channel *recv_cq_channel;
    struct rdma_cm_event *event;
    int qp_type;
};

struct rdma_conn_param {
    const void *private_data;
    uint8_t private_data_len;
    uint8_t responder_resources;
    uint8_t initiator_depth;
    uint8_t flow_control;
    uint8_t retry_count;
    uint8_t rnr_retry_count;
    uint8_t srq;
    uint32_t qp_num;
};

struct rdma_ud_param {
    const void *private_data;
    uint8_t private_data_len;
    struct ibv_ah_attr ah_attr;
    uint32_t qp_num;
    uint32_t qkey;
};

struct rdma_cm_event {
    struct rdma_cm_id *id;
    struct rdma_cm_id *listen_id;
    enum rdma_cm_event_type event;
    int status;
    union {
        struct rdma_conn_param conn;
        struct rdma_ud_param ud;
    } param;
};

#define RAI_PASSIVE     0x00000001
#define RAI_NUMERICHOST 0x00000002
#define RAI_NOROUTE     0x00000004
#define RAI_FAMILY      0x00000008

struct rdma_addrinfo {
    int ai_flags;
    int ai_family;
    int ai_qp_type;
    int ai_port_space;
    socklen_t ai_src_len;
    socklen_t ai_dst_len;
    struct sockaddr *ai_src_addr;
    struct sockaddr *ai_dst_addr;
    char *ai_src_canonname;
    char *ai_dst_canonname;
    size_t ai_route_len;
    void *ai_route;
    size_t ai_connect_len;
    void *ai_connect;
    struct rdma_addrinfo *ai_next;
};

#ifdef __cplusplus
}
#endif

#endif /* VALKEY_HAVE_SYSTEM_RDMA_CMA_H */
#endif /* VALKEY_RDMA_CMA_COMPAT_H */
