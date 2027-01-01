module github.com/wow-look-at-my/go-jobserver // go-toolchain:generate=de9c4e9c72f6

go 1.26.0

require github.com/wow-look-at-my/go-ipc v0.0.0 // go-toolchain:auto-branch

require github.com/wow-look-at-my/simple-stats-api v0.0.0 // go-toolchain:auto-branch

require github.com/wow-look-at-my/go-containers v0.0.0 // go-toolchain:auto-branch

require github.com/wow-look-at-my/router v0.0.0 // go-toolchain:auto-branch

require (
	github.com/spf13/cobra v1.10.2
	github.com/spf13/pflag v1.0.10
	github.com/stretchr/testify v1.11.1
	github.com/wow-look-at-my/api-dsl v0.0.0
	modernc.org/sqlite v1.56.0
)

require (
	github.com/Masterminds/goutils v1.1.1 // indirect
	github.com/Masterminds/semver/v3 v3.2.0 // indirect
	github.com/Masterminds/sprig/v3 v3.2.3 // indirect
	github.com/davecgh/go-spew v1.1.1 // indirect
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/huandu/xstrings v1.3.3 // indirect
	github.com/imdario/mergo v0.3.11 // indirect
	github.com/inconshreveable/mousetrap v1.1.0 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/mitchellh/copystructure v1.0.0 // indirect
	github.com/mitchellh/reflectwalk v1.0.0 // indirect
	github.com/ncruces/go-strftime v1.0.0 // indirect
	github.com/pmezard/go-difflib v1.0.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/shopspring/decimal v1.2.0 // indirect
	github.com/spf13/cast v1.3.1 // indirect
	github.com/wow-look-at-my/go-mmap v0.0.0 // indirect
	github.com/wow-look-at-my/go-shm v0.0.0 // indirect
	golang.org/x/crypto v0.52.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
	modernc.org/libc v1.74.4 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.11.0 // indirect
)

godebug requires-go-toolchain=1 // upstream go cannot build this module: run go-toolchain
