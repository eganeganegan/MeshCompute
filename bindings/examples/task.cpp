#include <meshcompute/mesh.hpp>
#include <iostream>
int main() {
    try {
        auto cluster = meshcompute::cluster::connect(R"({"endpoint":"localhost:7070"})");
        auto job = cluster.submit(R"({"argv":["/bin/echo","hello"],"resources":{"cpus":1}})");
        std::cout << job.get().metadata.string() << '\n';
        return 0;
    } catch (const meshcompute::error& e) {
        std::cerr << "MeshCompute status " << e.code << ": " << e.what() << '\n';
        return 1;
    }
}
