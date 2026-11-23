// The official C++ driver for SonicDB.
//
// It is a header-only wrapper over the C driver, which is the shape a C++
// driver should have: one ABI, no second protocol implementation to keep in
// step, and the memory managed by the type system rather than by the caller.
//
//   sonicdb::Client client("sonicdb://bench:token@127.0.0.1:5433/bench");
//   auto result = client.query("users | pick id, name");
//   for (const auto &row : result) {
//       std::cout << row.text(1) << "\n";
//   }
//
// A `Result` owns its rows and frees them in its destructor; a `Row` borrows
// from the Result it came from, so a Row must not outlive it.
#ifndef SONICDB_HPP
#define SONICDB_HPP

#include "sonicdb.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace sonicdb {

/// What a statement or a connection reported.
class Error : public std::runtime_error {
public:
    explicit Error(const std::string &message) : std::runtime_error(message) {}
};

/// One cell of a result.
class Value {
public:
    explicit Value(const sonic_value *value) : value_(value) {}

    /// The engine's type name, such as `U64` or `Text`.
    std::string kind() const { return sonic_value_kind(value_); }

    /// The value as text: a number's digits, a string's bytes, or empty for a
    /// null. Keeping the text is what makes a `u64` above 2^53 survive.
    std::string text() const { return sonic_value_text(value_); }

    /// Whether it is SQL NULL.
    bool is_null() const { return sonic_value_is_null(value_) != 0; }

    /// The value as a signed integer, when the kind is one and it fits.
    std::optional<std::int64_t> as_int64() const {
        if (is_null()) {
            return std::nullopt;
        }
        try {
            return std::stoll(text());
        } catch (const std::exception &) {
            return std::nullopt;
        }
    }

    /// The value as an unsigned integer, which is how a `u64` above `INT64_MAX`
    /// is read.
    std::optional<std::uint64_t> as_uint64() const {
        if (is_null() || (!text().empty() && text()[0] == '-')) {
            return std::nullopt;
        }
        try {
            return std::stoull(text());
        } catch (const std::exception &) {
            return std::nullopt;
        }
    }

    /// The value as a double, when the kind is a float.
    std::optional<double> as_double() const {
        if (is_null()) {
            return std::nullopt;
        }
        try {
            return std::stod(text());
        } catch (const std::exception &) {
            return std::nullopt;
        }
    }

    /// The value as a string, for the text kinds.
    std::optional<std::string> as_string() const {
        if (is_null()) {
            return std::nullopt;
        }
        return text();
    }

    /// The value as a bool, for the `Bool` kind.
    std::optional<bool> as_bool() const {
        if (kind() != "Bool") {
            return std::nullopt;
        }
        return text() == "true";
    }

private:
    const sonic_value *value_;
};

/// One row, borrowing its cells from the result.
class Row {
public:
    Row(const sonic_result *result, std::size_t row) : result_(result), row_(row) {}

    /// The cell at `column`.
    Value at(std::size_t column) const { return Value(sonic_value_at(result_, row_, column)); }

    /// The cell in the column with this name, or a null when there is none.
    Value operator[](const std::string &name) const {
        for (std::size_t column = 0; column < sonic_column_count(result_); column++) {
            if (name == sonic_column_name(result_, column)) {
                return at(column);
            }
        }
        return Value(nullptr);
    }

    /// The cell at `column`.
    Value operator[](std::size_t column) const { return at(column); }

    /// How many cells the row has.
    std::size_t size() const { return sonic_column_count(result_); }

private:
    const sonic_result *result_;
    std::size_t row_;
};

/// A result, which owns its rows.
class Result {
public:
    explicit Result(sonic_result *result) : result_(result) {}
    ~Result() {
        if (result_ != nullptr) {
            sonic_result_free(result_);
        }
    }

    Result(const Result &) = delete;
    Result &operator=(const Result &) = delete;
    Result(Result &&other) noexcept : result_(other.result_) { other.result_ = nullptr; }
    Result &operator=(Result &&other) noexcept {
        if (this != &other) {
            if (result_ != nullptr) {
                sonic_result_free(result_);
            }
            result_ = other.result_;
            other.result_ = nullptr;
        }
        return *this;
    }

    /// How many rows it holds.
    std::size_t row_count() const { return sonic_row_count(result_); }

    /// How many columns it holds.
    std::size_t column_count() const { return sonic_column_count(result_); }

    /// The name of a column.
    std::string column_name(std::size_t column) const {
        return sonic_column_name(result_, column);
    }

    /// The engine's type name for a column.
    std::string column_type(std::size_t column) const {
        return sonic_column_type(result_, column);
    }

    /// How many rows the statement changed.
    std::uint64_t affected() const { return sonic_affected(result_); }

    /// The row at `index`.
    Row at(std::size_t index) const { return Row(result_, index); }

    /// The row at `index`.
    Row operator[](std::size_t index) const { return at(index); }

    /// The result as a vector of rows, for a caller that wants to keep them.
    std::vector<Row> rows() const {
        std::vector<Row> out;
        out.reserve(row_count());
        for (std::size_t index = 0; index < row_count(); index++) {
            out.push_back(at(index));
        }
        return out;
    }

    /// A range-for over the rows.
    class Iterator {
    public:
        Iterator(const sonic_result *result, std::size_t index) : result_(result), index_(index) {}
        Row operator*() const { return Row(result_, index_); }
        Iterator &operator++() {
            index_++;
            return *this;
        }
        bool operator!=(const Iterator &other) const { return index_ != other.index_; }

    private:
        const sonic_result *result_;
        std::size_t index_;
    };

    Iterator begin() const { return Iterator(result_, 0); }
    Iterator end() const { return Iterator(result_, row_count()); }

private:
    sonic_result *result_;
};

/// One connection.
class Client {
public:
    /// Connect with a connection string.
    explicit Client(const std::string &dsn, int timeout_ms = 0) {
        client_ = sonic_open(dsn.c_str(), timeout_ms);
        if (client_ == nullptr || sonic_error(client_)[0] != '\0') {
            const std::string message =
                client_ == nullptr ? "cannot open a connection" : sonic_error(client_);
            if (client_ != nullptr) {
                sonic_close(client_);
            }
            throw Error(message);
        }
    }

    ~Client() {
        if (client_ != nullptr) {
            sonic_close(client_);
        }
    }

    Client(const Client &) = delete;
    Client &operator=(const Client &) = delete;
    Client(Client &&other) noexcept : client_(other.client_) { other.client_ = nullptr; }

    /// Run a statement and answer its rows.
    Result query(const std::string &sql) const { return query(sql, {}); }

    /// Run a statement with text parameters.
    Result query(const std::string &sql, const std::vector<std::string> &parameters) const {
        std::vector<const char *> pointers;
        pointers.reserve(parameters.size());
        for (const auto &parameter : parameters) {
            pointers.push_back(parameter.c_str());
        }
        sonic_result *result =
            sonic_query(client_, sql.c_str(), pointers.empty() ? nullptr : pointers.data(),
                        pointers.size());
        if (result == nullptr) {
            throw Error(sonic_error(client_));
        }
        return Result(result);
    }

    /// Run a statement and answer how many rows it changed.
    std::uint64_t execute(const std::string &sql) const { return execute(sql, {}); }

    /// Run a statement with text parameters and answer the affected count.
    std::uint64_t execute(const std::string &sql,
                          const std::vector<std::string> &parameters) const {
        std::vector<const char *> pointers;
        pointers.reserve(parameters.size());
        for (const auto &parameter : parameters) {
            pointers.push_back(parameter.c_str());
        }
        std::int64_t affected =
            sonic_execute(client_, sql.c_str(), pointers.empty() ? nullptr : pointers.data(),
                          pointers.size());
        if (affected < 0) {
            throw Error(sonic_error(client_));
        }
        return static_cast<std::uint64_t>(affected);
    }

    /// Check that the server is alive.
    void ping() const {
        if (sonic_ping(client_) != 0) {
            throw Error(sonic_error(client_));
        }
    }

    /// The last error, which is empty when there is none.
    std::string error() const { return sonic_error(client_); }

private:
    sonic_client *client_ = nullptr;
};

} // namespace sonicdb

#endif // SONICDB_HPP
