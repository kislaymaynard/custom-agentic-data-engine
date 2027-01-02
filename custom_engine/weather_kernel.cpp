#include <cstddef>
#include <cstdint>

struct WeatherGroup {
    std::int64_t key, records, missing, flagged, accepted, sum;
};

extern "C" int weather_reduce(const unsigned char *data, std::size_t length, WeatherGroup *groups, std::size_t capacity) {
    if (length % 270 || !capacity || capacity > 65536) return -1;
    std::size_t used = 0;
    WeatherGroup *current = nullptr;
    for (std::size_t offset = 0; offset < length; offset += 270) {
        auto row = data + offset;
        if (row[269] != '\n') return -2;
        std::int64_t key = 0;
        for (int pos = 17; pos < 21; ++pos) key = key * 256 + row[pos];
        if (!current || current->key != key) {
            std::size_t index = 0;
            while (index < used && groups[index].key != key) ++index;
            if (index == capacity) return -3;
            current = groups + index;
            if (index == used) {
                *current = WeatherGroup{key, 0, 0, 0, 0, 0};
                ++used;
            }
        }
        ++current->records;
        for (int start = 21; start < 269; start += 8) {
            int pos = start;
            const int end = start + 5;
            while (pos < end && row[pos] == ' ') ++pos;
            const bool negative = pos < end && row[pos] == '-';
            if (negative) ++pos;
            if (pos == end) return -4;
            int value = 0;
            for (; pos < end; ++pos) {
                int digit = row[pos] - '0';
                if (digit < 0 || digit > 9) return -4;
                value = value * 10 + digit;
            }
            if (negative) value = -value;
            if (value == -9999) ++current->missing;
            else if (row[start + 6] != ' ') ++current->flagged;
            else {
                ++current->accepted;
                current->sum += value;
            }
        }
    }
    return static_cast<int>(used);
}
