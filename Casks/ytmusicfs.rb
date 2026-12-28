cask "ytmusicfs" do
  arch arm: "aarch64", intel: "x86_64"

  version "0.4.0"
  sha256 arm:   "710acc3ee77ffae6dee141b139eb66d4a624ff7b8017488b5eb00a3923125527",
         intel: "795c09cc99b7cf487ae24bca85c338ce326742a1e7f536d8d8cb1977083773d8"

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
