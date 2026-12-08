"""Use the project's Nix compiler closure for every C ABI adapter."""

load("@rules_nixpkgs_cc//:cc.bzl", "nixpkgs_cc_configure")
load("@rules_nixpkgs_core//:nixpkgs.bzl", "nixpkgs_local_repository")

def _native_cc_impl(_ctx):
    nixpkgs_local_repository(
        name = "native_nixpkgs",
        nix_file = Label("@rules_lean//nix:toolchain.nix"),
        nix_file_deps = [
            Label("@rules_lean//nix:default.nix"),
            Label("@rules_lean//nix:lean-overlay.nix"),
            Label("@rules_lean//nix:sources.json"),
        ],
    )
    nixpkgs_cc_configure(
        name = "nix_cc",
        repository = "@native_nixpkgs",
        register = False,
        cc_std = "c++17",
    )

native_cc = module_extension(implementation = _native_cc_impl)
