#pragma once

#include <string>
#include <string_view>
#include <stdexcept>
#include <nlohmann/json.hpp>

class Config {
    public:
        static Config& instance();

        void load(const std::string& filepath);

        template<typename T>
        T get(std::string_view key) const {
            const auto& node = resolve(key);
            return node.get<T>();
        }

        template<typename T>
        T get(std::string_view key, const T& defaultValue) const {
            try {
                const auto& node = resolve(key);
                return node.get<T>();
            } catch (...) {
                return defaultValue;
            }
        }
    private:
        Config() = default;
        ~Config() = default;
        Config(const Config&) = delete;
        Config& operator=(const Config&) = delete;

        const nlohmann::json& resolve(std::string_view key) const;

        nlohmann::json data_;
        bool load_ = false;
};