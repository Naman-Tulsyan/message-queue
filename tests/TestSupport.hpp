#pragma once

#include <cassert>
#include <cstdlib>
#include <filesystem>
#include <stdexcept>
#include <unistd.h>

namespace fs = std::filesystem;

struct TestDirectory
{
    fs::path path;

    TestDirectory()
    {
        auto pattern = (fs::temp_directory_path() / "mq-XXXXXX").string();
        if (!::mkdtemp(pattern.data()))
            throw std::runtime_error("Cannot create test directory");
        path = pattern;
    }

    ~TestDirectory()
    {
        std::error_code ignored;
        fs::remove_all(path, ignored);
    }
};

template <typename Error, typename Fn>
void expectError(Fn &&operation)
{
    try
    {
        operation();
    }
    catch (const Error &)
    {
        return;
    }
    assert(false && "Expected operation to fail");
}
