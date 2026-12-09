#pragma once
#include <string>
#include <unistd.h>

namespace coordination {

// Distinguishes processes today; machine_id is reused for multi-host clusters later.
struct InstanceIdentity {
    std::string instance_id;  // e.g. crawler-a from --node-id / membership self
    std::string machine_id;   // hostname of this OS instance
    int pid = 0;
};

inline InstanceIdentity current_instance(const std::string& instance_id) {
    char host[256];
    host[0] = '\0';
    gethostname(host, sizeof(host) - 1);
    return InstanceIdentity{instance_id, host[0] ? host : "localhost", static_cast<int>(getpid())};
}

} // namespace coordination