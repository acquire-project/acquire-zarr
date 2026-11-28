#pragma once

#include "array.hh"
#include "array.dimensions.hh"
#include "definitions.hh"

#include "nlohmann/json.hpp"

#include <map>
#include <unordered_map>
#include <utility>

namespace zarr {
class Downsampler
{
  public:
    Downsampler(std::shared_ptr<ArrayConfig> config,
                ZarrDownsamplingMethod method);

    /**
     * @brief Add a full-resolution frame to the downsampler.
     * @note Downsampled frames are cached internally and can be retrieved, per
     * level, by calling take_frame().
     * @param frame The full-resolution frame data.
     */
    void add_frame(std::vector<uint8_t>& frame);

    /**
     * @brief Get the downsampled frame for the given level, removing it from
     * the internal cache if found. Return false if the frame was not found.
     * @note This method is not idempotent. It will remove the downsampled frame
     * from the internal cache.
     * @param[in] level The level of detail to get.
     * @param[out] frame_data The downsampled frame data.
     * @return True if the downsampled frame was found, false otherwise.
     */
    bool take_frame(int level, std::vector<uint8_t>& frame_data);

    const std::unordered_map<int, std::shared_ptr<zarr::ArrayConfig>>&
    writer_configurations() const;

    std::string downsampling_method() const;
    nlohmann::json get_metadata() const;

  private:
    // chosen once, per data type and method, in the constructor
    using ScaleFunT = ByteVector (*)(ConstByteSpan, size_t&, size_t&);
    using Average2FunT = void (*)(ByteVector&, ConstByteSpan);

    ZarrDownsamplingMethod method_;

    ScaleFunT scale_fun_ = nullptr;
    Average2FunT average2_fun_ = nullptr;

    std::unordered_map<int, std::shared_ptr<ArrayConfig>>
      writer_configurations_;
    std::unordered_map<int, ByteVector> downsampled_frames_;
    // frames waiting for their Z partner, keyed by (level, offset among the
    // frames that arrive between two consecutive Z planes)
    std::map<std::pair<int, uint64_t>, ByteVector> partial_scaled_frames_;
    std::unordered_map<int, uint32_t> level_frame_count_;

    // frames that arrive between two consecutive Z planes: the product of the
    // sizes of the acquisition dimensions inside Z, excluding Y and X
    uint64_t frames_per_z_plane_ = 1;

    size_t n_levels_() const;

    void make_writer_configurations_(std::shared_ptr<ArrayConfig> config);
    void emplace_downsampled_frame_(int level, const ByteVector& frame_data);
};
} // namespace zarr