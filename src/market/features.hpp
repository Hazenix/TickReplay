#pragma once

#include "market/book.hpp"
#include <boost/json.hpp>

namespace tick {

inline constexpr Number feature_version = 1;
void add_features(boost::json::object& view, const Book* book);

} // namespace tick
