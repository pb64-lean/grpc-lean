/**
 * PostgreSQL repository FFI for the Lean grpc_service example.
 *
 * This file intentionally returns only plain encoded strings to Lean. The
 * generated protobuf records and the gRPC server are constructed in Lean.
 */

#include "user_repository.h"

#include <lean/lean.h>
#include <pqxx/pqxx>

#include <cerrno>
#include <cstdint>
#include <exception>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

extern "C" void lean_initialize_thread();

static void ensure_lean_thread() {
    thread_local bool initialized = (lean_initialize_thread(), true);
    (void)initialized;
}

static const char* CONNECTION_STRING =
    "host=localhost port=5433 dbname=userservice user=postgres";

namespace {

std::string base64_encode(const std::string& input) {
    static constexpr char alphabet[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

    std::string out;
    out.reserve(((input.size() + 2) / 3) * 4);

    for (std::size_t i = 0; i < input.size(); i += 3) {
        const std::uint32_t b0 = static_cast<unsigned char>(input[i]);
        const std::uint32_t b1 =
            (i + 1 < input.size()) ? static_cast<unsigned char>(input[i + 1]) : 0;
        const std::uint32_t b2 =
            (i + 2 < input.size()) ? static_cast<unsigned char>(input[i + 2]) : 0;
        const std::uint32_t value = (b0 << 16) | (b1 << 8) | b2;

        out.push_back(alphabet[(value >> 18) & 0x3f]);
        out.push_back(alphabet[(value >> 12) & 0x3f]);
        out.push_back((i + 1 < input.size()) ? alphabet[(value >> 6) & 0x3f] : '=');
        out.push_back((i + 2 < input.size()) ? alphabet[value & 0x3f] : '=');
    }

    return out.empty() ? "-" : out;
}

void add_token(std::vector<std::string>& tokens, const std::string& token) {
    tokens.push_back(token);
}

void add_string(std::vector<std::string>& tokens, const std::string& value) {
    add_token(tokens, base64_encode(value));
}

template <typename T>
void add_number(std::vector<std::string>& tokens, T value) {
    add_token(tokens, std::to_string(value));
}

void add_bool(std::vector<std::string>& tokens, bool value) {
    add_token(tokens, value ? "1" : "0");
}

void add_user(std::vector<std::string>& tokens, const pqxx::row& row) {
    add_number(tokens, row["id"].as<std::uint64_t>());
    add_string(tokens, row["username"].as<std::string>());
    add_string(tokens, row["email"].as<std::string>());
    add_number(tokens, row["status"].as<std::uint32_t>());
}

void add_empty_user(std::vector<std::string>& tokens) {
    add_number(tokens, 0);
    add_string(tokens, "");
    add_string(tokens, "");
    add_number(tokens, 0);
}

std::string join_tokens(const std::vector<std::string>& tokens) {
    std::ostringstream out;
    for (std::size_t i = 0; i < tokens.size(); ++i) {
        if (i != 0) {
            out << ' ';
        }
        out << tokens[i];
    }
    return out.str();
}

lean_object* ok_string(const std::string& value) {
    return lean_io_result_mk_ok(lean_mk_string(value.c_str()));
}

lean_object* error_string(const std::exception& e, const char* operation) {
    std::cerr << "[user_repository] " << operation << " error: " << e.what() << std::endl;
    return lean_io_result_mk_error(lean_mk_io_user_error(lean_mk_string(e.what())));
}

std::string lean_string_to_std(b_lean_obj_arg value) {
    const char* data = lean_string_cstr(value);
    const std::size_t size = lean_string_size(value);
    return std::string(data, size == 0 ? 0 : size - 1);
}

// libpqxx truncates text at NUL, even in parameterized queries.
lean_object* validate_user_text(const std::string& username, const std::string& email) {
    if (username.find('\0') != std::string::npos || email.find('\0') != std::string::npos) {
        return lean_io_result_mk_error(lean_mk_io_error_invalid_argument(
            EINVAL, lean_mk_string("Username and email must not contain NUL bytes")));
    }
    return nullptr;
}

lean_object* user_write_error(const std::string& message) {
    std::vector<std::string> tokens;
    add_bool(tokens, false);
    add_empty_user(tokens);
    add_string(tokens, message);
    return ok_string(join_tokens(tokens));
}

// The analytics fixtures intentionally share emails. Both write paths lock
// the target email until commit. READ COMMITTED gives the subsequent conflict
// check a fresh snapshot after any wait. Call before the first query.
bool lock_email_if_fits(pqxx::work& txn, const std::string& email) {
    txn.exec0("SET TRANSACTION ISOLATION LEVEL READ COMMITTED");
    // VARCHAR(255) drops excess trailing spaces on assignment. Only take
    // the lock if the entire text fits, counting characters as PostgreSQL does.
    return !txn.exec_params(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0)) "
        "WHERE char_length($1::text) <= 255", email).empty();
}

}  // namespace

extern "C" {

lean_object* user_repository_get_user(std::uint64_t user_id) {
    ensure_lean_thread();
    try {
        pqxx::connection conn(CONNECTION_STRING);
        pqxx::work txn(conn);
        pqxx::result rows = txn.exec_params(
            "SELECT id, username, email, status FROM users WHERE id = $1",
            user_id);

        std::vector<std::string> tokens;
        if (rows.empty()) {
            add_bool(tokens, false);
            add_empty_user(tokens);
        } else {
            add_bool(tokens, true);
            add_user(tokens, rows[0]);
        }
        return ok_string(join_tokens(tokens));
    } catch (const std::exception& e) {
        return error_string(e, "GetUser");
    }
}

lean_object* user_repository_get_user_with_email_matches(std::uint64_t user_id) {
    ensure_lean_thread();
    try {
        pqxx::connection conn(CONNECTION_STRING);
        pqxx::work txn(conn);

        pqxx::result rows = txn.exec_params(
            "SELECT id, username, email, status FROM users WHERE id = $1",
            user_id);

        std::vector<std::string> tokens;
        if (rows.empty()) {
            add_bool(tokens, false);
            add_empty_user(tokens);
            add_number(tokens, 0);
            return ok_string(join_tokens(tokens));
        }

        const auto user = rows[0];
        const std::string user_email = user["email"].as<std::string>();
        pqxx::result matches = txn.exec_params(
            "SELECT id, username, email, status FROM users "
            "WHERE email = $1 AND id != $2 ORDER BY id",
            user_email, user_id);

        add_bool(tokens, true);
        add_user(tokens, user);
        add_number(tokens, matches.size());
        for (const auto& match : matches) {
            add_user(tokens, match);
        }
        return ok_string(join_tokens(tokens));
    } catch (const std::exception& e) {
        return error_string(e, "GetUserWithEmailMatches");
    }
}

lean_object* user_repository_create_user(b_lean_obj_arg username, b_lean_obj_arg email) {
    ensure_lean_thread();
    try {
        const std::string username_str = lean_string_to_std(username);
        const std::string email_str = lean_string_to_std(email);
        if (auto* error = validate_user_text(username_str, email_str)) {
            return error;
        }

        pqxx::connection conn(CONNECTION_STRING);
        pqxx::work txn(conn);
        if (!lock_email_if_fits(txn, email_str)) {
            return user_write_error("Email exceeds 255 characters");
        }

        pqxx::result check = txn.exec_params(
            "SELECT 1 FROM users WHERE username = $1",
            username_str);
        if (!check.empty()) {
            return user_write_error("Username already exists");
        }

        check = txn.exec_params(
            "SELECT 1 FROM users WHERE email = $1",
            email_str);
        if (!check.empty()) {
            return user_write_error("Email already exists");
        }

        pqxx::result inserted = txn.exec_params(
            "INSERT INTO users (username, email, status) VALUES ($1, $2, 1) "
            "RETURNING id, username, email, status",
            username_str, email_str);
        txn.commit();

        std::vector<std::string> tokens;
        add_bool(tokens, true);
        add_user(tokens, inserted[0]);
        add_string(tokens, "");
        return ok_string(join_tokens(tokens));
    } catch (const std::exception& e) {
        return error_string(e, "CreateUser");
    }
}

lean_object* user_repository_update_user(
    std::uint64_t user_id,
    std::uint8_t has_username, b_lean_obj_arg username,
    std::uint8_t has_email, b_lean_obj_arg email,
    std::uint8_t has_status, std::uint32_t status) {
    ensure_lean_thread();
    try {
        const std::string username_str = has_username ? lean_string_to_std(username) : "";
        const std::string email_str = has_email ? lean_string_to_std(email) : "";
        if (auto* error = validate_user_text(username_str, email_str)) {
            return error;
        }

        pqxx::connection conn(CONNECTION_STRING);
        pqxx::work txn(conn);
        if (has_email && !lock_email_if_fits(txn, email_str)) {
            return user_write_error("Email exceeds 255 characters");
        }

        std::string query = "UPDATE users SET ";
        bool first = true;

        if (has_username) {
            pqxx::result check = txn.exec_params(
                "SELECT 1 FROM users WHERE username = $1 AND id != $2 "
                "AND EXISTS (SELECT 1 FROM users WHERE id = $2)",
                username_str, user_id);
            if (!check.empty()) {
                return user_write_error("Username already taken");
            }
            query += "username = " + txn.quote(username_str);
            first = false;
        }

        if (has_email) {
            pqxx::result check = txn.exec_params(
                "SELECT 1 FROM users WHERE email = $1 AND id != $2 "
                "AND EXISTS (SELECT 1 FROM users WHERE id = $2)",
                email_str, user_id);
            if (!check.empty()) {
                return user_write_error("Email already taken");
            }
            if (!first) {
                query += ", ";
            }
            query += "email = " + txn.quote(email_str);
            first = false;
        }

        if (has_status) {
            if (!first) {
                query += ", ";
            }
            query += "status = " + txn.quote(status);
            first = false;
        }

        // An empty patch is a read. Otherwise the mutation itself determines
        // whether a concurrent DELETE already removed this user.
        const auto rows = first
            ? txn.exec_params("SELECT id, username, email, status FROM users WHERE id = $1", user_id)
            : txn.exec_params(query + " WHERE id = $1 RETURNING id, username, email, status", user_id);
        if (rows.empty()) {
            return user_write_error("User not found");
        }
        txn.commit();
        std::vector<std::string> tokens;
        add_bool(tokens, true);
        add_user(tokens, rows[0]);
        add_string(tokens, "");
        return ok_string(join_tokens(tokens));
    } catch (const std::exception& e) {
        return error_string(e, "UpdateUser");
    }
}

lean_object* user_repository_delete_user(std::uint64_t user_id) {
    ensure_lean_thread();
    try {
        pqxx::connection conn(CONNECTION_STRING);
        pqxx::work txn(conn);

        const auto deleted = txn.exec_params(
            "DELETE FROM users WHERE id = $1 RETURNING id",
            user_id);

        std::vector<std::string> tokens;
        if (deleted.empty()) {
            add_bool(tokens, false);
            add_string(tokens, "User not found");
            return ok_string(join_tokens(tokens));
        }

        txn.commit();

        add_bool(tokens, true);
        add_string(tokens, "");
        return ok_string(join_tokens(tokens));
    } catch (const std::exception& e) {
        return error_string(e, "DeleteUser");
    }
}

lean_object* user_repository_list_users(
    std::uint32_t limit, std::uint32_t offset,
    std::uint8_t has_status_filter, std::uint32_t status_filter) {
    ensure_lean_thread();
    try {
        pqxx::connection conn(CONNECTION_STRING);
        pqxx::work txn(conn);

        std::string base_query = "SELECT id, username, email, status FROM users";
        std::string count_query = "SELECT COUNT(*) FROM users";

        if (has_status_filter) {
            const std::string filter = " WHERE status = " + txn.quote(status_filter);
            base_query += filter;
            count_query += filter;
        }

        pqxx::result count_result = txn.exec(count_query);
        const std::uint32_t total_count = count_result[0][0].as<std::uint32_t>();

        base_query += " ORDER BY id";
        if (limit > 0) {
            base_query += " LIMIT " + std::to_string(limit);
        }
        if (offset > 0) {
            base_query += " OFFSET " + std::to_string(offset);
        }

        pqxx::result rows = txn.exec(base_query);
        std::vector<std::string> tokens;
        add_number(tokens, total_count);
        add_number(tokens, rows.size());
        for (const auto& row : rows) {
            add_user(tokens, row);
        }
        return ok_string(join_tokens(tokens));
    } catch (const std::exception& e) {
        return error_string(e, "ListUsers");
    }
}

}  // extern "C"
