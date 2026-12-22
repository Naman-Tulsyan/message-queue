#pragma once

#include <string>

namespace mq
{

    struct Message
    {
        std::string key;
        std::string payload;
    };

} // namespace mq
