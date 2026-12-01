#include "meshcompute/mesh.hpp"
#include <cassert>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <sstream>
#include <cstring>
static std::vector<uint8_t> doubles(std::initializer_list<double> values){std::vector<uint8_t> result;for(double d:values){uint64_t b;std::memcpy(&b,&d,8);for(int i=0;i<8;i++)result.push_back(static_cast<uint8_t>(b>>(8*i)));}return result;}
int main(int argc,char **argv){using namespace meshcompute;
    if(argc==4 && std::string(argv[1])=="--group"){
        std::ifstream input(argv[2]);std::stringstream source;source<<input.rdbuf();auto joined=request::start(0,source.str()).get();group g(joined.handle);int rank=std::atoi(argv[3]);
        if(rank==0)g.call("{\"api_version\":1,\"op\":\"send\",\"destination\":1,\"tag\":4001,\"layout\":{\"dtype\":\"f64\",\"shape\":[1]}}",doubles({42})).get();
        else {auto got=g.call("{\"api_version\":1,\"op\":\"receive\",\"source\":0,\"tag\":4001}").get();auto expected=doubles({42});assert(got.data.size()==expected.size()&&!std::memcmp(got.data.data(),expected.data(),expected.size()));}
        auto a=g.array("{\"api_version\":1,\"op\":\"array_create\",\"shape\":[2,2],\"precision\":\"f64\"}",doubles({double(rank*2+1),double(rank*2+2)}));
        auto t=a.transpose();auto all=t.gather();auto expected=doubles({1,3,2,4});assert(all.data.size()==expected.size()&&!std::memcmp(all.data.data(),expected.data(),expected.size()));a.close();t.close();g.finish();std::cout<<"group-ok\n";return 0;
    }
    assert(argc==2);const char *token=std::getenv("MESH_OPERATOR_TOKEN");assert(token);
    task_future future=[&]{auto c=cluster::connect("{\"endpoint\":\""+std::string(argv[1])+"\",\"token\":\""+token+"\"}");auto workers=c.workers();assert(!workers.metadata.string().empty());return c.submit("{\"argv\":[\"/bin/echo\",\"cpp-binding\"]}");}();
    // The future owns a retained client reference after the cluster's RAII scope ends.
    auto result=future.get();assert(result.job_state==4);std::cout<<"cpp-client-ok\n";
}
