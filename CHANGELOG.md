# Changelog

## [0.6.0](https://github.com/phiilu/netz-noe-smartmeter/compare/v0.5.3...v0.6.0) (2026-12-28)


### Features

* the energy community backfill also fills Restnetzbezug for the time before joining ([#94](https://github.com/phiilu/netz-noe-smartmeter/issues/94)) ([@mblamauer](https://github.com/mblamauer)) ([bf3dc23](https://github.com/phiilu/netz-noe-smartmeter/commit/bf3dc230601dc12553db00d911ed27d2869dfcfa))


### Bug Fixes

* the backfill no longer skips a year when its request fails ([#95](https://github.com/phiilu/netz-noe-smartmeter/issues/95)) ([@steiner-dominik](https://github.com/steiner-dominik)) ([d561042](https://github.com/phiilu/netz-noe-smartmeter/commit/d5610421c2d4945ba4731d305dd90209ad867ceb))
* the backfill status no longer gets stuck on running ([#90](https://github.com/phiilu/netz-noe-smartmeter/issues/90)) ([@phiilu](https://github.com/phiilu)) ([47c6b70](https://github.com/phiilu/netz-noe-smartmeter/commit/47c6b701f4325f483c7d41391bc21d0f57b84e1b))
* the backfill status no longer says failed when everything was written ([#92](https://github.com/phiilu/netz-noe-smartmeter/issues/92)) ([@phiilu](https://github.com/phiilu)) ([43b3319](https://github.com/phiilu/netz-noe-smartmeter/commit/43b331959c7c18041f1915452f88bbff86f09e0b))
* the portal is asked less often while it limits requests or is under maintenance ([#89](https://github.com/phiilu/netz-noe-smartmeter/issues/89)) ([@phiilu](https://github.com/phiilu)) ([2c5efab](https://github.com/phiilu/netz-noe-smartmeter/commit/2c5efab68dacb33076c96953840f78aceae2df84))

## [0.5.3](https://github.com/phiilu/netz-noe-smartmeter/compare/v0.5.2...v0.5.3) (2026-12-26)


### Bug Fixes

* a backfill keeps the history the portal no longer has ([#87](https://github.com/phiilu/netz-noe-smartmeter/issues/87)) ([0e8261d](https://github.com/phiilu/netz-noe-smartmeter/commit/0e8261d10239d66eb2ea7670c6536ac512a37256))

## [0.5.2](https://github.com/phiilu/netz-noe-smartmeter/compare/v0.5.1...v0.5.2) (2026-12-25)


### Bug Fixes

* energy community statistics fill in outages of up to 31 days on their own ([#84](https://github.com/phiilu/netz-noe-smartmeter/issues/84)) ([414f18d](https://github.com/phiilu/netz-noe-smartmeter/commit/414f18d594e12da28691251b940191724996ee07))
* sensors update again despite the portal's certificate error (CERTIFICATE_VERIFY_FAILED) ([#83](https://github.com/phiilu/netz-noe-smartmeter/issues/83)) ([10b7950](https://github.com/phiilu/netz-noe-smartmeter/commit/10b7950c78c9c4f5e09bfdfe1acd6cf001b53f70))

## [0.5.1](https://github.com/phiilu/netz-noe-smartmeter/compare/v0.5.0...v0.5.1) (2026-12-16)


### Bug Fixes

* sensors no longer stay unknown for hours when the portal can't be reached ([#76](https://github.com/phiilu/netz-noe-smartmeter/issues/76)) ([55b36c6](https://github.com/phiilu/netz-noe-smartmeter/commit/55b36c6ad25610b3295073dda86477a0b1858089))

## [0.5.0](https://github.com/phiilu/netz-noe-smartmeter/compare/v0.4.0...v0.5.0) (2026-12-14)


### Features

* peak demand statistic, monthly peak sensors and get_peak_demand action ([#63](https://github.com/phiilu/netz-noe-smartmeter/issues/63)) ([c8ec25a](https://github.com/phiilu/netz-noe-smartmeter/commit/c8ec25af1d023a546c60f032aa6662a4de7c2651))


### Bug Fixes

* keep the meter id out of connection error messages ([#62](https://github.com/phiilu/netz-noe-smartmeter/issues/62)) ([2cc0a09](https://github.com/phiilu/netz-noe-smartmeter/commit/2cc0a0924582eb9f0130c1750e464fb584b3e6b7))


### Documentation

* peak times are the slot start, the portal shows the end ([#70](https://github.com/phiilu/netz-noe-smartmeter/issues/70)) ([1435858](https://github.com/phiilu/netz-noe-smartmeter/commit/14358587cee28c1d7b9f45a4161103eb50b69ff8))
* recipes with screenshots, every example run as a test ([#67](https://github.com/phiilu/netz-noe-smartmeter/issues/67)) ([988b3e1](https://github.com/phiilu/netz-noe-smartmeter/commit/988b3e16208bc9a1dd18eb3a1fb48f5422cde0a6))
* shorter README and recipes, install from the Marketplace ([#68](https://github.com/phiilu/netz-noe-smartmeter/issues/68)) ([5b3575a](https://github.com/phiilu/netz-noe-smartmeter/commit/5b3575a2eeba322e6216c6e44f795786496182e2))
* the peak table reads two years from the demand statistic ([#71](https://github.com/phiilu/netz-noe-smartmeter/issues/71)) ([14e7eaa](https://github.com/phiilu/netz-noe-smartmeter/commit/14e7eaa72bcd524128864cdac4237d773b31781c))

## [0.4.0](https://github.com/phiilu/netz-noe-smartmeter/compare/v0.3.1...v0.4.0) (2026-11-23)


### Features

* add energy community (EEG) sensors ([#49](https://github.com/phiilu/netz-noe-smartmeter/issues/49)) ([966673e](https://github.com/phiilu/netz-noe-smartmeter/commit/966673e4ae3f8ba2e9e70a1a4c3dbc70cae243fc))
* import the energy community split as hourly statistics ([#52](https://github.com/phiilu/netz-noe-smartmeter/issues/52)) ([34304bb](https://github.com/phiilu/netz-noe-smartmeter/commit/34304bbcf39875f84ea2bf3243ea78a3ddd55b3a))


### Bug Fixes

* say which statistics the backfill clears ([#55](https://github.com/phiilu/netz-noe-smartmeter/issues/55)) ([2895120](https://github.com/phiilu/netz-noe-smartmeter/commit/2895120d2fbb2bf5be8c880c7dc946b57508eec5))


### Documentation

* keep the EEG sensors out of the Energy Dashboard ([#51](https://github.com/phiilu/netz-noe-smartmeter/issues/51)) ([ae7da51](https://github.com/phiilu/netz-noe-smartmeter/commit/ae7da5141f186c3577e480166f9d64d5ec5af07b))

## [0.3.1](https://github.com/phiilu/netz-noe-smartmeter/compare/v0.3.0...v0.3.1) (2026-11-02)


### Bug Fixes

* include Sunday in the weekly consumption ([#34](https://github.com/phiilu/netz-noe-smartmeter/issues/34)) ([b863210](https://github.com/phiilu/netz-noe-smartmeter/commit/b863210b44ee946fe411b5d8a07a950bd81008cd))
* keep the completed period until the new one is published ([#36](https://github.com/phiilu/netz-noe-smartmeter/issues/36)) ([d097d9e](https://github.com/phiilu/netz-noe-smartmeter/commit/d097d9ee5f54f4e0972cde353f55c7596ade4b40))
* keep the meter id out of the logs ([#44](https://github.com/phiilu/netz-noe-smartmeter/issues/44)) ([fd02a3d](https://github.com/phiilu/netz-noe-smartmeter/commit/fd02a3ddee277e12e2324f3a04c426c25e73a910))
* log in again when the portal session expired ([#39](https://github.com/phiilu/netz-noe-smartmeter/issues/39)) ([333691b](https://github.com/phiilu/netz-noe-smartmeter/commit/333691bfd802eb135935704657f79ecf23230b77))
* use state class total with last_reset for consumption sensors ([#27](https://github.com/phiilu/netz-noe-smartmeter/issues/27)) ([aac3620](https://github.com/phiilu/netz-noe-smartmeter/commit/aac36206eaa006fc14cf3a41b01c5ee229d4b20b))

## [0.3.0](https://github.com/phiilu/netz-noe-smartmeter/compare/v0.2.1...v0.3.0) (2026-10-25)


### Features

* report portal maintenance instead of a generic login error ([#24](https://github.com/phiilu/netz-noe-smartmeter/issues/24)) ([2de2d62](https://github.com/phiilu/netz-noe-smartmeter/commit/2de2d6273239d239af801b29cc5a35cca29967c0))

## [0.2.1](https://github.com/phiilu/netz-noe-smartmeter/compare/v0.2.0...v0.2.1) (2026-10-25)


### Bug Fixes

* redact meter id and statistic id from diagnostics ([#18](https://github.com/phiilu/netz-noe-smartmeter/issues/18)) ([96ad99b](https://github.com/phiilu/netz-noe-smartmeter/commit/96ad99be69fe5168729dedd2907ce2ede7bf1225))
