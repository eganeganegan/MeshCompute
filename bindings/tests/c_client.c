#include "meshcompute/mesh.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
static void checked(int code,mesh_buffer_v1 *error){if(code){fprintf(stderr,"ABI error %d: %.*s\n",code,(int)error->len,error->data?(const char*)error->data:"");exit(2);}assert(mesh_buffer_free_v1(error)==0);}
static mesh_reply_v1 call(uint64_t owner,const char *json,const uint8_t *data,size_t size){
    uint64_t request=0;mesh_buffer_v1 error={0};checked(mesh_request_start_v1(owner,(const uint8_t*)json,strlen(json),data,size,&request,&error),&error);
    mesh_reply_v1 reply={0};int code;
    do {code=mesh_request_poll_v1(request,25,&reply,&error);}while(code==MESH_PENDING);
    checked(code,&error);checked(mesh_handle_release_v1(request,&error),&error);return reply;
}
static void clear(mesh_reply_v1 *reply){assert(mesh_buffer_free_v1(&reply->metadata)==0);assert(mesh_buffer_free_v1(&reply->data)==0);}
static char *text(mesh_buffer_v1 buffer){char *value=malloc(buffer.len+1);assert(value);memcpy(value,buffer.data,buffer.len);value[buffer.len]=0;return value;}
static char *read_file(const char *path){FILE *f=fopen(path,"rb");assert(f);assert(fseek(f,0,SEEK_END)==0);long n=ftell(f);assert(n>=0);rewind(f);char *value=calloc((size_t)n+1,1);assert(value);assert(fread(value,1,(size_t)n,f)==(size_t)n);fclose(f);return value;}
static void release(uint64_t id){mesh_buffer_v1 error={0};checked(mesh_handle_release_v1(id,&error),&error);}
static void encode_double(double value,uint8_t *out){uint64_t bits;memcpy(&bits,&value,8);for(int i=0;i<8;i++)out[i]=(uint8_t)(bits>>(i*8));}
static double decode_double(const uint8_t *data){uint64_t bits=0;for(int i=0;i<8;i++)bits|=(uint64_t)data[i]<<(i*8);double value;memcpy(&value,&bits,8);return value;}
static void group_test(const char *file,int rank){
    char *config=read_file(file);mesh_reply_v1 joined=call(0,config,NULL,0);free(config);uint64_t group=joined.handle;clear(&joined);
    uint8_t values[16];encode_double(42,values);
    mesh_reply_v1 point;
    if(rank==0)point=call(group,"{\"api_version\":1,\"op\":\"send\",\"destination\":1,\"tag\":4001,\"layout\":{\"dtype\":\"f64\",\"shape\":[1]}}",values,8);
    else {point=call(group,"{\"api_version\":1,\"op\":\"receive\",\"source\":0,\"tag\":4001}",NULL,0);assert(point.data.len==8 && decode_double(point.data.data)==42);}
    clear(&point);encode_double(rank*2+1,values);encode_double(rank*2+2,values+8);
    mesh_reply_v1 a=call(group,"{\"api_version\":1,\"op\":\"array_create\",\"shape\":[2,2],\"precision\":\"f64\"}",values,16);uint64_t array=a.handle;clear(&a);
    mesh_reply_v1 t=call(array,"{\"api_version\":1,\"op\":\"array_transpose\"}",NULL,0);uint64_t transposed=t.handle;clear(&t);
    mesh_reply_v1 all=call(transposed,"{\"api_version\":1,\"op\":\"array_gather\"}",NULL,0);double expected[4]={1,3,2,4};assert(all.data.len==32);for(int i=0;i<4;i++)assert(decode_double(all.data.data+i*8)==expected[i]);clear(&all);
    release(array);release(transposed);mesh_reply_v1 closed=call(group,"{\"api_version\":1,\"op\":\"group_close\"}",NULL,0);clear(&closed);release(group);puts("group-ok");
}
int main(int argc,char **argv){
    assert(mesh_abi_version_v1()>>16==1);assert(sizeof(mesh_buffer_v1)==24 && sizeof(mesh_reply_v1)==72);
    if(argc==4 && !strcmp(argv[1],"--group")){group_test(argv[2],atoi(argv[3]));return 0;}
    assert(argc==2);const char *token=getenv("MESH_OPERATOR_TOKEN");assert(token&&strlen(token)==64);char request[4096];
    int length=snprintf(request,sizeof(request),"{\"api_version\":1,\"op\":\"connect\",\"config\":{\"endpoint\":\"%s\",\"token\":\"%s\"}}",argv[1],token);assert(length>0 && (size_t)length<sizeof(request));mesh_reply_v1 connected=call(0,request,NULL,0);uint64_t client=connected.handle;clear(&connected);
    mesh_reply_v1 workers=call(client,"{\"api_version\":1,\"op\":\"workers\"}",NULL,0);char *w=text(workers.metadata);assert(strstr(w,"workers"));free(w);clear(&workers);
    mesh_reply_v1 submitted=call(client,"{\"api_version\":1,\"op\":\"submit\",\"task\":{\"argv\":[\"/bin/sh\",\"-c\",\"printf c-binding > result.txt\"],\"outputs\":[{\"path\":\"result.txt\"}]}}",NULL,0);uint64_t job=submitted.job_id;assert(job);clear(&submitted);
    snprintf(request,sizeof(request),"{\"api_version\":1,\"op\":\"wait_job\",\"id\":%llu,\"timeout_ms\":15000}",(unsigned long long)job);mesh_reply_v1 result=call(client,request,NULL,0);assert(result.job_state==4);clear(&result);
    const uint8_t payload[]="c-artifact";mesh_reply_v1 put=call(client,"{\"api_version\":1,\"op\":\"put_bytes\"}",payload,sizeof(payload));char *p=text(put.metadata);char *digest=strstr(p,"sha256:");assert(digest);char key[72];memcpy(key,digest,71);key[71]=0;snprintf(request,sizeof(request),"{\"api_version\":1,\"op\":\"get_bytes\",\"digest\":\"%s\"}",key);free(p);clear(&put);mesh_reply_v1 get=call(client,request,NULL,0);assert(get.data.len==sizeof(payload)&&!memcmp(get.data.data,payload,sizeof(payload)));clear(&get);release(client);puts("c-client-ok");return 0;
}
