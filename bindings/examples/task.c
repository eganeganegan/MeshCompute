#include <meshcompute/mesh.h>
#include <inttypes.h>
#include <stdio.h>
#include <string.h>

static int call(uint64_t owner, const char *json, mesh_reply_v1 *reply) {
    mesh_buffer_v1 error={0}; uint64_t request=0;
    int code=mesh_request_start_v1(owner,(const uint8_t*)json,strlen(json),NULL,0,&request,&error);
    if(code==MESH_OK) {
        do { code=mesh_request_poll_v1(request,25,reply,&error); } while(code==MESH_PENDING);
    }
    if(code!=MESH_OK && error.len) fwrite(error.data,1,error.len,stderr);
    mesh_buffer_free_v1(&error);
    if(request) mesh_handle_release_v1(request,NULL);
    return code;
}
static void free_reply(mesh_reply_v1 *reply) {
    mesh_buffer_free_v1(&reply->metadata); mesh_buffer_free_v1(&reply->data);
}
int main(void) {
    if ((mesh_abi_version_v1()>>16)!=MESH_ABI_MAJOR) return 2;
    mesh_reply_v1 connected={0},submitted={0},finished={0}; uint64_t client=0;
    int code=call(0,"{\"api_version\":1,\"op\":\"connect\",\"config\":{\"endpoint\":\"localhost:7070\"}}",&connected);
    if(code==MESH_OK) {
        client=connected.handle;
        code=call(client,"{\"api_version\":1,\"op\":\"submit\",\"task\":{\"argv\":[\"/bin/echo\",\"hello\"]}}",&submitted);
    }
    if(code==MESH_OK) {
        char json[160];
        snprintf(json,sizeof(json),"{\"api_version\":1,\"op\":\"wait_job\",\"id\":%" PRIu64 ",\"timeout_ms\":30000}",submitted.job_id);
        code=call(client,json,&finished);
        if(code==MESH_OK) {
            fwrite(finished.metadata.data,1,finished.metadata.len,stdout);
            if(finished.job_state!=4) code=MESH_REMOTE_ERROR;
        }
    }
    free_reply(&finished); free_reply(&submitted); free_reply(&connected);
    if(client) mesh_handle_release_v1(client,NULL);
    return code==MESH_OK ? 0 : 1;
}
