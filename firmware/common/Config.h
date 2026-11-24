#pragma once
#include <stdint.h>
#ifndef APP_CLOCK_SI5351
#define APP_CLOCK_SI5351 0
#endif
#ifndef APP_DEVICE_ID_VALUE
#error "Choose an explicit board/sensor environment"
#endif
#ifndef APP_NODE_ID
#define APP_NODE_ID APP_DEVICE_ID_VALUE
#endif
#ifndef APP_FIRMWARE_VERSION
#define APP_FIRMWARE_VERSION "3.0.1"
#endif
#ifndef APP_REQUIRE_TIME_SYNC
// Field builds gate sampling on GNSS/PPS. Bench builds set this to 0 so the
// sensor can be validated indoors; timestamps are then flagged untrusted.
#define APP_REQUIRE_TIME_SYNC 1
#endif
#ifndef APP_CLOCK_ACCEPT_PPM
#define APP_CLOCK_ACCEPT_PPM 100
#endif
#ifndef APP_BENCH_EPOCH_US
// Pseudo epoch used only when APP_REQUIRE_TIME_SYNC=0 and GNSS has no fix.
#define APP_BENCH_EPOCH_US 1767225600000000ULL  // 2026-01-01T00:00:00Z
#endif
namespace Config {
constexpr bool si5351Clock = APP_CLOCK_SI5351 != 0;
constexpr uint16_t nodeId = APP_NODE_ID;
static_assert(nodeId >= 1001 && nodeId <= 1008, "APP_NODE_ID must be 1001..1008");
constexpr float uplinkMHzFor(uint16_t id) {
  return 470.3f + float(id - 1001) * 0.2f;
}
constexpr uint32_t clockHz = 32000;
constexpr float clockTolerancePpm = APP_CLOCK_ACCEPT_PPM;
constexpr bool samplingRateAllowed(uint16_t rate) {
  return rate == 50 || rate == 100;
}
constexpr uint8_t spreadingFactorForRate(uint16_t rate) {
  return rate == 100 ? 5 : 6;
}
constexpr uint32_t serialBaud = 460800;
constexpr uint32_t gpsBaud = 115200;
constexpr float controlMHz = 470.3f;
constexpr float uplinkMHz = uplinkMHzFor(nodeId);
constexpr float bandwidthKHz = 125.0f;
constexpr uint8_t spreadingFactor = 6;
constexpr uint8_t codingRate = 5;
constexpr uint8_t syncWord = 0x12;
constexpr uint16_t preamble = 12;
constexpr int8_t powerDbm = 14;
constexpr uint8_t maxSamples = 25;
constexpr uint16_t queueCapacity = 128;
constexpr uint32_t warmupUs = 100000;
constexpr uint32_t cycleUs = 5000000;
constexpr uint32_t normalUplinkEndUs = 4000000;
constexpr uint32_t downlinkEndUs = 4250000;
constexpr uint32_t responseEndUs = 4450000;
constexpr uint32_t responseDelayMs = 30;
}  // namespace Config
