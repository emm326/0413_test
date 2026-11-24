#include <cmath>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>

#include "Arduino.h"
#include "Config.h"
#include "Wire.h"
#include "clock/ClockMeasurement.h"
#include "clock/Si5351.h"
#include "clock/Si5351Profile.h"
#include "sensor/StartupCheck.h"

TwoWire Wire;
TestSerial Serial;

void pinMode(int, int) {}
void digitalWrite(int, int) {}
int digitalRead(int) { return 0; }
void delay(unsigned long) {}
void delayMicroseconds(unsigned int) {}
unsigned long millis() { return 0; }

namespace {
void require(bool condition, const char* message) {
  if (!condition) {
    throw std::runtime_error(message);
  }
}

bool near(double actual, double expected, double tolerance) {
  return std::fabs(actual - expected) <= tolerance;
}

void testProfileAndRegisters() {
  require(Si5351Profile::configuredHz() > 31999.99f &&
              Si5351Profile::configuredHz() < 32000.01f,
          "Si5351 profile does not calculate 32.000 kHz");
  const Si5351Profile::Divider pll = Si5351Profile::pllDivider();
  require(pll.p1 == 3682 && pll.p2 == 38 && pll.p3 == 125,
          "PLL A divider constants are incorrect");
  const Si5351Profile::Divider ms = Si5351Profile::multisynthDivider();
  require(ms.p1 == 50688 && ms.p2 == 0 && ms.p3 == 1,
          "Multisynth divider constants are incorrect");
  require(Si5351Profile::rDividerCode == 6, "R divider code is not 64");

  Wire = TwoWire{};
  Si5351 clock;
  require(clock.begin(Wire, 35, 42), "Si5351 initialization failed");
  require(Wire.sda == 35 && Wire.scl == 42 && Wire.frequency == 100000,
          "Si5351 did not initialize the expected I2C bus");

  const uint8_t expectedPll[8] = {0x00, 0x7d, 0x00, 0x0e,
                                  0x62, 0x00, 0x00, 0x26};
  for (size_t i = 0; i < sizeof(expectedPll); ++i) {
    require(Wire.registers[26 + i] == expectedPll[i],
            "PLL register output does not match the calculated divider");
  }
  const uint8_t expectedMs[8] = {0x00, 0x01, 0x60, 0xc6,
                                 0x00, 0x00, 0x00, 0x00};
  for (size_t i = 0; i < sizeof(expectedMs); ++i) {
    require(Wire.registers[42 + i] == expectedMs[i],
            "Multisynth register output does not match the calculated divider");
  }
  require(Wire.registers[16] == 0x0f, "CLK0 control is not fractional PLLA 8 mA");
  require(Wire.registers[3] == 0xfe, "CLK0 output is not the only enabled output");
  require(Wire.registers[183] == 0xc0, "crystal load capacitance is not 10 pF");
  require(clock.verifyConfig(), "Si5351 register readback verification failed");

  require(clock.setEnabled(false), "Si5351 disable failed");
  require(!clock.enabled() && Wire.registers[3] == 0xff,
          "Si5351 disable did not turn off the output");
  require(clock.setEnabled(true), "Si5351 re-enable failed");
  require(clock.enabled() && clock.verifyConfig(),
          "Si5351 output did not return to the verified profile");
}

void measureAtRate(uint16_t rate) {
  ClockMeasurementWindow window;
  const uint32_t intervalUs = 1000000U / rate;
  const uint16_t tickStep = static_cast<uint16_t>(32000U / rate);
  const uint32_t intervals = static_cast<uint32_t>(rate) * 20U;
  uint16_t timestamp = 65000;
  uint64_t localUs = 0;
  bool completed = false;
  ClockMeasurement result;

  for (uint32_t i = 0; i <= intervals; ++i) {
    require(window.add(timestamp, localUs),
            "timestamp measurement rejected a valid sample");
    if (window.ready(localUs)) {
      require(window.calculate(result), "20 s timestamp window did not calculate");
      completed = true;
      break;
    }
    timestamp = static_cast<uint16_t>(timestamp + tickStep);
    localUs += intervalUs;
  }
  require(completed, "timestamp measurement did not become ready after 20 s");
  require(near(result.hz, 32000.0, 0.5), "measured frequency is not 32 kHz");
  require(near(result.ppm, 0.0, 0.1), "measured frequency is not within 0 ppm");
  require(result.elapsedUs == 20000000ULL, "measurement elapsed time is not 20 s");
  require(result.samples == intervals + 1, "measurement sample count is incorrect");
}

void testMeasurementAtBothRates() {
  measureAtRate(50);
  measureAtRate(100);
  ClockMeasurementAccumulator accumulator;
  const uint16_t tickStep = 321;
  uint16_t timestamp = 0;
  uint64_t localUs = 0;
  bool completed = false;
  ClockMeasurement result;
  for (uint32_t i = 0; i <= 2000; ++i) {
    if (accumulator.add(timestamp, localUs, result)) {
      completed = true;
      break;
    }
    timestamp = static_cast<uint16_t>(timestamp + tickStep);
    localUs += 10000;
  }
  require(completed && accumulator.measured(), "accumulator did not complete");
  require(near(result.hz, 32100.0, 0.5),
          "accumulator did not report the injected clock error");
  require(result.ppm > 100.0, "clock drift outside +/-100 ppm was not rejected");
}

void testMeasurementGap() {
  ClockMeasurementWindow window;
  require(window.add(0, 0), "first gap sample was rejected");
  require(window.add(640, 20000), "second gap sample was rejected");
  require(window.add(1280, 1000000), "gap reset sample was rejected");
  require(!window.ready(1000000), "idle gap was joined into the measurement window");
  ClockMeasurement result;
  require(!window.calculate(result), "incomplete post-gap window calculated");
}

void testStartupAndRatePolicy() {
  SensorChecks::StartupCheck noEdges = {0, 8, 0, true, true, true};
  require(SensorChecks::startupPassed(noEdges, true, false),
          "Si5351 startup should not require a GPIO edge count");
  require(!SensorChecks::startupPassed(noEdges, true, true),
          "legacy startup accepted a missing external clock edge window");
  require(SensorChecks::startupPassed(noEdges, false, true),
          "internal-clock startup rejected a valid sensor check");

  SensorChecks::StartupCheck validEdges = {0, 8, 3200, true, true, true};
  require(SensorChecks::startupPassed(validEdges, true, true),
          "valid external clock edge count was rejected");

  require(Config::samplingRateAllowed(50) && Config::samplingRateAllowed(100),
          "50/100 Hz rates are not accepted");
  require(!Config::samplingRateAllowed(60), "unsupported rate was accepted");
  require(Config::spreadingFactorForRate(50) == 6 &&
              Config::spreadingFactorForRate(100) == 5,
          "rate-to-spreading-factor policy is incorrect");
  require(Config::si5351Clock, "Si5351 test build did not enable the clock profile");
}
}  // namespace

int main() {
  struct Test {
    const char* name;
    void (*run)();
  };
  const Test tests[] = {
      {"profile_and_registers", testProfileAndRegisters},
      {"measurement_50_and_100_hz", testMeasurementAtBothRates},
      {"measurement_gap", testMeasurementGap},
      {"startup_and_rate_policy", testStartupAndRatePolicy},
  };
  unsigned failures = 0;
  for (const Test& test : tests) {
    try {
      test.run();
      std::cout << "PASS " << test.name << '\n';
    } catch (const std::exception& error) {
      ++failures;
      std::cout << "FAIL " << test.name << ": " << error.what() << '\n';
    }
  }
  std::cout << "RESULT " << (sizeof(tests) / sizeof(tests[0]) - failures)
            << '/' << (sizeof(tests) / sizeof(tests[0])) << " passed\n";
  return failures == 0 ? 0 : 1;
}
