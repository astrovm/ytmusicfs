cask "ytmusicfs" do
  arch arm: "aarch64", intel: "x86_64"

  version "0.3.0"
  sha256 arm:   "705cbe7a25114fdb89b71ba913433a4f65deb9d6aa769c19b481ab949a67c188",
         intel: "26c32d282943f76135508ee2015aa40ca7c7ee01f9b0a6addfeed383f6a918b6"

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
