cask "ytmusicfs" do
  arch arm: "aarch64", intel: "x86_64"

  version "0.5.0"
  sha256 arm:   "20477aef0925139e563bd59e278e4767daf5fe32071af7989af3bfd5fa479055",
         intel: "fcc91698ecc43520d61f70cde1d98734b588e66427e01b2b989284fad62b8ad0"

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
