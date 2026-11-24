#pragma once

#include <Arduino.h>

#include "clock/ClockMeasurement.h"

#if APP_CLOCK_SI5351
#include "clock/Si5351.h"
#endif

class SampleClock {
 public:
  bool begin(int pin);
  bool setOutputEnabled(bool enabled);
  // Old MCPWM builds count edges. Si5351 builds validate the register profile.
  bool verifyOutput(uint32_t windowMs, uint32_t minEdges, uint32_t maxEdges);
  uint32_t measureEdges(uint32_t windowMs);
  bool recover();
  bool padUsable() const;
  void update(bool ppsHealthy);
  uint64_t edgeCount() const;
  bool measured() const;
  bool healthy() const;
  float hz() const;
  float ppm() const;
  bool configValid();

  // Si5351 builds derive CLKIN frequency from FIFO timestamps. These calls are
  // no-ops in the old MCPWM builds.
  bool observeTimestamp(uint16_t timestamp, uint64_t localUs);
  void resetMeasurement();
  uint32_t measurementSamples() const;
  uint64_t measurementTicks() const;
  uint64_t measurementElapsedUs() const;
  const char* lastError() const;

  static void IRAM_ATTR onPps(uint64_t localUs);

 private:
#if APP_CLOCK_SI5351
  Si5351 device_;
  ClockMeasurementAccumulator measurement_;
  bool configured_ = false;
  bool outputEnabled_ = false;
  bool configFailed_ = false;
#else
  static bool configureCounter(int pin);
  bool startCarrier(int pin);
  bool restartCarrier();
  uint32_t pollEdges(uint32_t windowUs);
  int outputPin_ = -1;
  bool padOk_ = false;
  static void IRAM_ATTR onOverflow(void*);
  static uint64_t IRAM_ATTR edges();
  uint32_t consumed_ = 0, seconds_ = 0;
  uint64_t firstEdges_ = 0, lastLocal_ = 0;
  float measuredHz_ = 0, ppm_ = 0;
  bool measured_ = false;
#endif
};
