#pragma once

#include <stdexcept>
#include <string_view>

namespace mq
{
    inline void validateConsumerNames(std::string_view group, std::string_view topic)
    {
        if (group.empty() || group.size() > 255 || group.find('\0') != group.npos)
            throw std::invalid_argument("Invalid consumer group");
        if (topic.empty() || topic.size() > 255 || topic == "." || topic == ".." ||
            topic.find('/') != topic.npos || topic.find('\0') != topic.npos)
            throw std::invalid_argument("Invalid topic name");
    }
}
