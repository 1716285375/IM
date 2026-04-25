#include "config.h"
#include "logger.h"

#include <fstream>

Config& Config::instance() {
    static Config config;
    return config;
}

void Config::load(const std::string& filepath) {
    std::ifstream file(filepath);
    if (!file.is_open()) {
        throw std::runtime_error("Cannot open config file: " + filepath);
    }

    try {
        data_ = nlohmann::json::parse(file);
        load_ = true;
        LOG_INFO("Config loaded from: ", filepath);
    } catch (const nlohmann::json::parse_error& e) {
        throw std::runtime_error(std::string("Config parse error: ") + e.what());
    }
}

const nlohmann::json& Config::resolve(std::string_view key) const {
    if (!load_) {
        throw std::runtime_error("Config not loaded yet");
    }

    const nlohmann::json* node = &data_;
    std::string_view remaining = key;

    while (!remaining.empty()) {
        auto dot = remaining.find('.');
        std::string_view segment;

        if (dot == std::string_view::npos) {
            segment = remaining;
            remaining = {};
        } else {
            segment = remaining.substr(0, dot);
            remaining = remaining.substr(dot + 1);
        }

        std::string segStr(segment);
        auto it = node->find(segStr);
        if (it == node->end()) {
            throw std::runtime_error(
                std::string("Config key not found: ") + std::string(key));
        }
        node = &(*it);
    }

    return *node;
}