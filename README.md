# patched-releases

This branch only holds `.github/workflows/patched-release.yml`. It rebuilds each upstream Ether stable release with
[braedonsaunders/ether#950](https://github.com/braedonsaunders/ether/pull/950) applied and publishes it as release
`v<version>-pr950` (linux amd64 .deb + binary + `stable.json` feed). The homelab updater reads that feed.
It publishes nothing for an upstream tag that already contains #950. Run it by hand from the Actions tab (optional `tag`, `force`).
