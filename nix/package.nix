{ lib, buildGoModule }:
buildGoModule {
  pname = "trok";
  version = "0.2.0";

  src = ../.;
  vendorHash = "sha256-+EFWuSZ8IOCIRx19vFMfFu6Fs6JmxEHj2vLywGK8U/8=";

  meta = {
    license = lib.licenses.mit;
    maintainers = with lib.maintainers; [ tuxdotrs ];
    mainProgram = "trok";
  };
}
