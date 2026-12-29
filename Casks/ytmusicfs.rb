cask "ytmusicfs" do
  arch arm: "aarch64", intel: "x86_64"

  version "0.6.0"
  sha256 arm:   "a9f78209857361c4776b51dd15ab5d919083b1bc118c0839f5c3f2b879d772e3",
         intel: "032753c405aa4862ee1edbafaafce5f3d32e10f6936631c3bb4d19848c3ac4f8"

  url "https://github.com/astrovm/ytmusicfs/releases/download/v#{version}/YTMusicFS-v#{version}-macos-#{arch}.zip"
  name "YTMusicFS"
  desc "YouTube Music in a classic player, and as a folder"
  homepage "https://github.com/astrovm/ytmusicfs"

  depends_on macos: :tahoe

  app "YTMusicFS.app"
  binary "#{appdir}/YTMusicFS.app/Contents/MacOS/ytmusicfs"

  # Apple did not check this app, so macOS would refuse to open the download. The checksum above
  # tells that it is the one from the release.
  postflight_steps do
    run "/usr/bin/xattr", args: ["-dr", "com.apple.quarantine", "{{appdir}}/YTMusicFS.app"]
  end

  zap launchctl: "io.github.astrovm.YTMusicFS.mount",
      trash:     [
        "~/.cache/ytmusicfs",
        "~/.config/ytmusicfs",
        "~/.local/share/ytmusicfs",
        "~/Library/LaunchAgents/io.github.astrovm.YTMusicFS.mount.plist",
        "~/Library/Saved Application State/io.github.astrovm.YTMusicFS.savedState",
      ]
end
