#include <array>
#include <charconv>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>
#include <string_view>

struct Totals {
    std::int64_t records = 0, missing = 0, flagged = 0, accepted = 0, sum = 0;
};

int integer(std::string_view field) {
    auto first = field.find_first_not_of(' ');
    if (first == field.npos) throw std::runtime_error("empty numeric field");
    int value;
    auto end = field.data() + field.size();
    auto result = std::from_chars(field.data() + first, end, value);
    if (result.ec != std::errc() || result.ptr != end) throw std::runtime_error("bad numeric field");
    return value;
}

int main(int argc, char **argv) try {
    if (argc != 6) throw std::runtime_error("expected count, block size, JSON, TXT, TSV");
    std::ios::sync_with_stdio(false);
    std::cin.tie(nullptr);
    const auto count = std::stoll(argv[1]), block = std::stoll(argv[2]);
    std::ofstream json(argv[3], std::ios::binary), text(argv[4], std::ios::binary), reference(argv[5]);
    std::map<std::string, Totals> totals;
    std::array<char, 270> buffer;
    for (std::int64_t index = 0; index < count; ++index) {
        if (!std::cin.read(buffer.data(), buffer.size()) || buffer.back() != '\n')
            throw std::runtime_error("incomplete source record");
        std::string_view row(buffer.data(), 269);
        for (unsigned char byte : row)
            if (byte < 32 || byte > 126 || byte == '"' || byte == '\\')
                throw std::runtime_error("unsupported source character");
        auto station = row.substr(0, 11), year = row.substr(11, 4), month = row.substr(15, 2);
        auto element = row.substr(17, 4), daily = row.substr(21);
        if (integer(year) < 1000 || integer(month) < 1 || integer(month) > 12)
            throw std::runtime_error("invalid date");
        auto &group = totals[std::string(element)];
        ++group.records;
        for (int day = 0; day < 31; ++day) {
            auto slot = daily.substr(day * 8, 8);
            int value = integer(slot.substr(0, 5));
            if (value == -9999) ++group.missing;
            else if (slot[6] != ' ') ++group.flagged;
            else {
                ++group.accepted;
                group.sum += value;
            }
        }
        json << (index == 0 ? '[' : ' ') << "{\"station\":\"" << station
             << "\",\"yyyymm\":" << year << month << ",\"element\":\"" << element
             << "\",\"daily\":\"" << daily << "\"}" << (index + 1 == count ? ']' : ',') << '\n';
        text << "station=" << station << "  year=" << year << "  month=" << month
             << "  element=" << element << "  observations=|" << daily << "|\n";
        if ((index + 1) % block == 0 || index + 1 == count) {
            for (auto &[name, group] : totals)
                reference << index / block << '\t' << name << '\t' << group.records << '\t'
                          << group.missing << '\t' << group.flagged << '\t' << group.accepted << '\t'
                          << group.sum << '\n';
            totals.clear();
            if (!reference || !json || !text) throw std::runtime_error("write failed");
        }
    }
    json.close();
    text.close();
    reference.close();
    if (!json || !text || !reference) throw std::runtime_error("close failed");
    return 0;
} catch (const std::exception &error) {
    std::cerr << error.what() << '\n';
    return 1;
}
