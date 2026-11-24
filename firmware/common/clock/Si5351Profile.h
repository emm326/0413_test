#pragma once

#include <cstdint>

namespace Si5351Profile {
constexpr uint32_t crystalHz = 25000000UL;
constexpr uint32_t outputHz = 32000UL;
constexpr uint8_t pllA = 32;
constexpr uint32_t pllNum = 96;
constexpr uint32_t pllDen = 125;
constexpr uint32_t multisynthDiv = 400;
constexpr uint32_t multisynthNum = 0;
constexpr uint32_t multisynthDen = 1;
constexpr uint8_t rDivider = 64;
constexpr uint8_t rDividerCode = 6;  // SI5351_R_DIV_64

struct Divider {
  uint32_t p1;
  uint32_t p2;
  uint32_t p3;
};

constexpr Divider divider(uint32_t integer, uint32_t numerator,
                          uint32_t denominator) {
  return {(128U * integer) +
              (128U * numerator) / denominator - 512U,
          (128U * numerator) -
              denominator * ((128U * numerator) / denominator),
          denominator};
}

constexpr Divider pllDivider() {
  return divider(pllA, pllNum, pllDen);
}

constexpr Divider multisynthDivider() {
  return divider(multisynthDiv, multisynthNum, multisynthDen);
}

// Fractional mode is mandatory here. Si5351 integer mode only permits 4/6/8.
constexpr uint8_t clk0Control = 0x0F;
constexpr uint8_t outputsEnabled = 0xFE;  // CLK0 only; register bits are active-low.
constexpr uint8_t outputsDisabled = 0xFF;
constexpr uint8_t crystalLoad10pF = 0xC0;

constexpr float configuredHz() {
  return static_cast<float>(crystalHz) *
         static_cast<float>(pllA * pllDen + pllNum) /
         static_cast<float>(pllDen) /
         static_cast<float>(multisynthDiv) /
         static_cast<float>(rDivider);
}
}  // namespace Si5351Profile