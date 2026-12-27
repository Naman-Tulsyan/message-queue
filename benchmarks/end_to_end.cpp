#include "EndToEndReport.hpp"

#include <iostream>

int main(int argc, char **argv)
{
    using namespace mq::bench;
    try
    {
        if (argc != 2)
            throw std::invalid_argument("Usage: end_to_end_benchmark NEW_DATA_DIRECTORY");
        constexpr std::size_t batches = 2048;
        constexpr auto messages = batches * batch_size * partitions;
        std::cout << "\nEnd-to-end broker benchmark\n"
                  << "  " << partitions << " producers  |  " << partitions << " consumers  |  "
                  << partitions << " partitions\n"
                  << "  " << batch_size << " messages per batch  |  " << payload_bytes << " bytes per message\n"
                  << "  TCP_NODELAY on  |  fsync before each publish acknowledgement\n"
                  << "\nRunning " << messageCount(messages) << " messages through the broker...\n"
                  << "Consumers verify each batch and commit their next offset.\n" << std::flush;

        const auto result = runEndToEnd(argv[1], batches);
        std::cout << formatResults(result, messages);
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
