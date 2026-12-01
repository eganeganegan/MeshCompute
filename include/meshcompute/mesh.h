#ifndef MESHCOMPUTE_MESH_H
#define MESHCOMPUTE_MESH_H
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
#define MESH_ABI_MAJOR 1u
#define MESH_ABI_MINOR 0u
/* 64-bit macOS/Linux. Sizes use size_t; handles and buffer IDs never contain pointers. */
typedef struct mesh_buffer_v1 { const uint8_t *data; size_t len; uint64_t id; } mesh_buffer_v1;
typedef struct mesh_reply_v1 {
    mesh_buffer_v1 metadata;
    mesh_buffer_v1 data;
    uint64_t handle;
    uint64_t job_id;
    int32_t job_state;
} mesh_reply_v1;
enum mesh_status_v1 {
    MESH_OK=0, MESH_PENDING=1, MESH_INVALID_ARGUMENT=2, MESH_INVALID_HANDLE=3,
    MESH_TRANSPORT_ERROR=4, MESH_AUTHENTICATION_ERROR=5, MESH_TIMEOUT=6,
    MESH_CANCELLED=7, MESH_REMOTE_ERROR=8, MESH_UNSUPPORTED=9, MESH_INTERNAL_ERROR=10,
    MESH_GROUP_FAILED=11
};
/* major in high 16 bits. No allocation or runtime startup. */
uint32_t mesh_abi_version_v1(void);
/* All inputs are copied before returning. NULL is allowed only for an empty span.
   Outputs must be fresh zeroed writable, aligned, non-overlapping caller-owned slots.
   Error may be NULL; otherwise it receives an owned JSON {code,message} buffer.
   Request metadata requires {"api_version":1,"op":"..."}. Bulk bytes are little endian. */
int32_t mesh_request_start_v1(uint64_t owner,const uint8_t *metadata,size_t metadata_len,
                             const uint8_t *data,size_t data_len,uint64_t *request,mesh_buffer_v1 *error);
/* wait_ms is 0..60000. Pending returns 1 with empty outputs. Completed results can be
   polled repeatedly; created handle ownership transfers once, on first successful poll.
   Repeated polls return the same handle ID, without acquiring another ownership reference.
   Every returned buffer is independently owned and must be freed, including error buffers. */
int32_t mesh_request_poll_v1(uint64_t request,uint32_t wait_ms,mesh_reply_v1 *reply,mesh_buffer_v1 *error);
/* Ordinary request cancellation stops local waiting; accepted jobs require cancel_job.
   Workflow cancellation is cooperative; poll to completion to confirm that known
   remote jobs reached terminal states.
   Cancelling/dropping a collective request aborts its group epoch. */
int32_t mesh_request_cancel_v1(uint64_t request,mesh_buffer_v1 *error);
/* Releasing a request drops local work; releasing a job's client never cancels that job.
   Group close is an explicit collective request, never an implicit destructor barrier. */
int32_t mesh_handle_release_v1(uint64_t handle,mesh_buffer_v1 *error);
/* Acquire a new independently releasable handle reference. */
int32_t mesh_handle_retain_v1(uint64_t handle,uint64_t *retained,mesh_buffer_v1 *error);
/* Never use free/delete on library buffers. Do not modify a returned slot. Clears it on
   success. Unknown IDs and copied-slot double frees return an error rather than freeing twice. */
int32_t mesh_buffer_free_v1(mesh_buffer_v1 *buffer);
#ifdef __cplusplus
}
#endif
#endif
