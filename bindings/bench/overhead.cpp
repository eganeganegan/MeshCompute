#include "meshcompute/mesh.hpp"
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <vector>
int main(int argc,char **argv){
    if(argc!=4)return 2;
    const std::string op=argv[1];const auto bytes=std::stoull(argv[2]);const auto iterations=std::stoull(argv[3]);
    if(bytes>64*1024*1024 || iterations==0 || iterations>1000000)return 2;
    std::vector<uint8_t> payload(bytes,42);volatile uint32_t sink=0;
    auto operation=[&]{if(op=="version"){sink=mesh_abi_version_v1();return;}auto result=meshcompute::request::start(0,"{\"api_version\":1,\"op\":\"echo\"}",payload).get();if(result.data.size()!=bytes)throw std::runtime_error("payload size changed");};
    for(int i=0;i<32;i++)operation();
    std::cout<<"{\"language\":\"cpp-raii\",\"operation\":\""<<op<<"\",\"bytes\":"<<bytes<<",\"iterations\":"<<iterations<<",\"batch_mean_ns\":[";
    for(int sample=0;sample<7;sample++){auto start=std::chrono::steady_clock::now();for(uint64_t i=0;i<iterations;i++)operation();auto elapsed=std::chrono::duration<double,std::nano>(std::chrono::steady_clock::now()-start).count();if(sample)std::cout<<",";std::cout<<elapsed/static_cast<double>(iterations);}
    std::cout<<"]}\n";static_cast<void>(sink);
}
