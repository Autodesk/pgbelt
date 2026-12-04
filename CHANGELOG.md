# Changelog

## [1.4.3](https://github.com/Autodesk/pgbelt/compare/v1.4.2...v1.4.3) (2026-12-04)


### Bug Fixes

* precheck leaves pglogical and dblink out of the extension comparison, since pgbelt creates them where they're missing (STOPS-8378) ([#1032](https://github.com/Autodesk/pgbelt/issues/1032)) ([32fe054](https://github.com/Autodesk/pgbelt/commit/32fe0548b6bc536546a77bf124c02ea8b52e315f))

## [1.4.2](https://github.com/Autodesk/pgbelt/compare/v1.4.1...v1.4.2) (2026-12-04)


### Bug Fixes

* use a database's existing pglogical node when its interface works, and flag it in precheck when it doesn't (STOPS-8378) ([#1030](https://github.com/Autodesk/pgbelt/issues/1030)) ([93df180](https://github.com/Autodesk/pgbelt/commit/93df1803e54ce423c6efc785d78a4caebcd99ee7))


### Documentation

* update usage docs ([#1018](https://github.com/Autodesk/pgbelt/issues/1018)) ([cad2768](https://github.com/Autodesk/pgbelt/commit/cad2768d2b4f68e7e1a707c6c0b916246f7ce26c))
* update usage docs ([#1031](https://github.com/Autodesk/pgbelt/issues/1031)) ([ccf2be9](https://github.com/Autodesk/pgbelt/commit/ccf2be9e0ff72582429a0361056469bff85c16dd))

## [1.4.1](https://github.com/Autodesk/pgbelt/compare/v1.4.0...v1.4.1) (2026-12-04)


### Bug Fixes

* diff-schemas treats a quoted lowercase name as the unquoted one ([#1026](https://github.com/Autodesk/pgbelt/issues/1026)) ([1f8f993](https://github.com/Autodesk/pgbelt/commit/1f8f9938fbbc0dbb94737582621a028ed9bc7a83))
* quote argument names that are keywords on the destination when dumping the schema (STOPS-8393) ([#1028](https://github.com/Autodesk/pgbelt/issues/1028)) ([dbd0fda](https://github.com/Autodesk/pgbelt/commit/dbd0fda1fff4f479540380daf077c294cf3c82d5))

## [1.4.0](https://github.com/Autodesk/pgbelt/compare/v1.3.0...v1.4.0) (2026-12-03)


### Features

* create-indexes builds indexes that are invalid on the source (STOPS-8389) ([#1023](https://github.com/Autodesk/pgbelt/issues/1023)) ([07b6c95](https://github.com/Autodesk/pgbelt/commit/07b6c95e4184e721dc4bbf098bc5022f951b5323))
* precheck reports invalid indexes on the source (STOPS-8388) ([#1022](https://github.com/Autodesk/pgbelt/issues/1022)) ([0eba52c](https://github.com/Autodesk/pgbelt/commit/0eba52cddfc88854dfb093ffe51f05e69af31b19))
* report schema load errors, compare object counts, flag keyword argument names (STOPS-8386) ([#1019](https://github.com/Autodesk/pgbelt/issues/1019)) ([7966107](https://github.com/Autodesk/pgbelt/commit/79661079d735bdfc346f8bf9727b4e27a6148b09))


### Bug Fixes

* diff-schemas compares definitions as the destination prints them (STOPS-8387) ([#1020](https://github.com/Autodesk/pgbelt/issues/1020)) ([cd01a0a](https://github.com/Autodesk/pgbelt/commit/cd01a0acc8d2ea6676e55a6bdfd2796aad0c1672))
* keep pglogical_role_status in precheck --json output ([#1021](https://github.com/Autodesk/pgbelt/issues/1021)) ([487be2a](https://github.com/Autodesk/pgbelt/commit/487be2a5aa2fae67c451bec3afdb9117e3c47058))

## [1.3.0](https://github.com/Autodesk/pgbelt/compare/v1.2.0...v1.3.0) (2026-12-03)


### Features

* use the configured pglogical_user role and never take over a role pgbelt didn't create ([#1006](https://github.com/Autodesk/pgbelt/issues/1006)) ([0e75fca](https://github.com/Autodesk/pgbelt/commit/0e75fca31fdaae1857c85044ef56ebd23b79dddb))


### Bug Fixes

* **diff-schemas:** don't report PG18's named NOT NULL constraints against a pre-18 side ([#1017](https://github.com/Autodesk/pgbelt/issues/1017)) ([bae5821](https://github.com/Autodesk/pgbelt/commit/bae5821e90beeb99d7ed45b25b7e0d36d4cf56d9))
* **validate-data:** keep random_100 random on empty samples, and compare row contents ([#1016](https://github.com/Autodesk/pgbelt/issues/1016)) ([b2995ae](https://github.com/Autodesk/pgbelt/commit/b2995ae4047ed3ec548059de22b7f9099c9fd9f6))


### Documentation

* update usage docs ([#1003](https://github.com/Autodesk/pgbelt/issues/1003)) ([c092f96](https://github.com/Autodesk/pgbelt/commit/c092f96726a9216866d7d6c4a119e5abca84a56e))

## [1.2.0](https://github.com/Autodesk/pgbelt/compare/v1.1.0...v1.2.0) (2026-12-02)


### Features

* name every connection pgbelt opens application_name pgbelt ([#1009](https://github.com/Autodesk/pgbelt/issues/1009)) ([475adc4](https://github.com/Autodesk/pgbelt/commit/475adc4fb90dfdd4205796f06b010a4ca3609c92))

## [1.1.0](https://github.com/Autodesk/pgbelt/compare/v1.0.0...v1.1.0) (2026-12-02)


### Features

* **connections:** leave out the check's own session and the root user ([#1007](https://github.com/Autodesk/pgbelt/issues/1007)) ([219bfbc](https://github.com/Autodesk/pgbelt/commit/219bfbcd38968af1bce706065418419b7c54b536))
* **precheck:** report pglogical extension versions and flag a mismatch ([#1005](https://github.com/Autodesk/pgbelt/issues/1005)) ([502dc30](https://github.com/Autodesk/pgbelt/commit/502dc30caacde348285f183791c98a18beea51ae))

## [1.0.0](https://github.com/Autodesk/pgbelt/compare/v0.22.0...v1.0.0) (2026-11-24)


### ⚠ BREAKING CHANGES

* the schema_name config option is replaced by schema_names in local and remote configs. Replace "schema_name": "app" with "schema_names": ["app"]. Configs that still set schema_name are rejected with an error. Configs that set neither still migrate public.

### Features

* migrate multiple schemas in parallel with schema_names ([#982](https://github.com/Autodesk/pgbelt/issues/982)) ([d09c351](https://github.com/Autodesk/pgbelt/commit/d09c35107479c22baa8b110cc7f20ac79a027ecf))

## [0.22.0](https://github.com/Autodesk/pgbelt/compare/v0.21.2...v0.22.0) (2026-11-21)


### Features

* dump and load extension-owned tables instead of failing precheck ([#994](https://github.com/Autodesk/pgbelt/issues/994)) ([8dac519](https://github.com/Autodesk/pgbelt/commit/8dac519f33fda465c7d45e8f7d229f7e860968de))


### Bug Fixes

* **check-connectivity:** report which side rejected a connection ([#993](https://github.com/Autodesk/pgbelt/issues/993)) ([4c8c04b](https://github.com/Autodesk/pgbelt/commit/4c8c04bbc9becf7f24b08ce138b3afe3da1bbcb5))


### Documentation

* update usage docs ([#995](https://github.com/Autodesk/pgbelt/issues/995)) ([d762b1e](https://github.com/Autodesk/pgbelt/commit/d762b1e27763aa6b2546aa684cff0e482c501dc0))

## [0.21.2](https://github.com/Autodesk/pgbelt/compare/v0.21.1...v0.21.2) (2026-06-01)


### Bug Fixes

* **sync-sequences:** PK path uses GREATEST(max(pk_col), src.last_value) ([#970](https://github.com/Autodesk/pgbelt/issues/970)) ([a684097](https://github.com/Autodesk/pgbelt/commit/a684097857cde812e262e3a865ef2c5c0bca5671))

## [0.21.1](https://github.com/Autodesk/pgbelt/compare/v0.21.0...v0.21.1) (2026-05-28)


### Bug Fixes

* analyze table pkeys needs to filter BASE TABLEs not just for no pkeys ([#968](https://github.com/Autodesk/pgbelt/issues/968)) ([50bf685](https://github.com/Autodesk/pgbelt/commit/50bf6853487a7a751b4fc5819e664874ead482b8))


### Documentation

* update usage docs ([#965](https://github.com/Autodesk/pgbelt/issues/965)) ([266b4d9](https://github.com/Autodesk/pgbelt/commit/266b4d9238f76a3a2bdad72c12c859af2ef512c9))

## [0.21.0](https://github.com/Autodesk/pgbelt/compare/v0.20.3...v0.21.0) (2026-05-27)


### Features

* **create-indexes:** add --concurrently flag ([#964](https://github.com/Autodesk/pgbelt/issues/964)) ([50cb3ea](https://github.com/Autodesk/pgbelt/commit/50cb3ea2c933e1bc7d9e9f9db33862012c649ed8))

## [0.20.3](https://github.com/Autodesk/pgbelt/compare/v0.20.2...v0.20.3) (2026-05-26)


### Bug Fixes

* when dropping NOT VALID contraints, need IF EXISTS ([#959](https://github.com/Autodesk/pgbelt/issues/959)) ([cf148e5](https://github.com/Autodesk/pgbelt/commit/cf148e5c04e4a241954b3424d965278e2e73083d))

## [0.20.2](https://github.com/Autodesk/pgbelt/compare/v0.20.1...v0.20.2) (2026-05-07)


### Bug Fixes

* **check-connectivity:** probe owner credentials with a 10s SELECT 1 ([#946](https://github.com/Autodesk/pgbelt/issues/946)) ([92886c2](https://github.com/Autodesk/pgbelt/commit/92886c2604952f4231c7b8300392fc9799078a56))


### Documentation

* update usage docs ([#947](https://github.com/Autodesk/pgbelt/issues/947)) ([3755984](https://github.com/Autodesk/pgbelt/commit/37559843b71df800b7f20d5ca3f8868fd53b9b91))

## [0.20.1](https://github.com/Autodesk/pgbelt/compare/v0.20.0...v0.20.1) (2026-05-05)


### Bug Fixes

* **reset:** exclude views from analyze_table_pkeys ([#942](https://github.com/Autodesk/pgbelt/issues/942)) ([a82cbb0](https://github.com/Autodesk/pgbelt/commit/a82cbb050ab949d9ccdbec1837a0dfb0edc4e98e))
* **tests:** await _compare_sequences in integration test ([#938](https://github.com/Autodesk/pgbelt/issues/938)) ([2962989](https://github.com/Autodesk/pgbelt/commit/296298943126af3a4b925342f0e2bbe7c049ee06))


### Documentation

* update usage docs ([#934](https://github.com/Autodesk/pgbelt/issues/934)) ([c9983e8](https://github.com/Autodesk/pgbelt/commit/c9983e8c49edd73b283f83088d59cbb1a1b1e2ed))

## [0.20.0](https://github.com/Autodesk/pgbelt/compare/v0.19.0...v0.20.0) (2026-04-29)


### Features

* diff-sequences per-DB table, JSON, and root connections ([#936](https://github.com/Autodesk/pgbelt/issues/936)) ([d0445be](https://github.com/Autodesk/pgbelt/commit/d0445bee9191632ada0e979f642f422328c43575))

## [0.19.0](https://github.com/Autodesk/pgbelt/compare/v0.18.2...v0.19.0) (2026-04-27)


### Features

* make login restore stateless and support forced reset ([#933](https://github.com/Autodesk/pgbelt/issues/933)) ([d011591](https://github.com/Autodesk/pgbelt/commit/d011591820ad66b4a526bb189549a730cd17e3e9))

## [0.18.2](https://github.com/Autodesk/pgbelt/compare/v0.18.1...v0.18.2) (2026-04-20)


### Bug Fixes

* handle asyncpg.Record in precheck --json extension builder ([#926](https://github.com/Autodesk/pgbelt/issues/926)) ([94b701d](https://github.com/Autodesk/pgbelt/commit/94b701dd5b96012c1d38aaa37557c351bc8f583d))

## [0.18.1](https://github.com/Autodesk/pgbelt/compare/v0.18.0...v0.18.1) (2026-04-03)


### Bug Fixes

* add side field to BaseSideResolver, inject in framework ([#914](https://github.com/Autodesk/pgbelt/issues/914)) ([b2a88e9](https://github.com/Autodesk/pgbelt/commit/b2a88e90843310ae942f985f61e6d9c60db9bb40))

## [0.18.0](https://github.com/Autodesk/pgbelt/compare/v0.17.0...v0.18.0) (2026-04-03)


### Features

* add BaseSideResolver for per-side remote config resolution ([#912](https://github.com/Autodesk/pgbelt/issues/912)) ([53f8fd0](https://github.com/Autodesk/pgbelt/commit/53f8fd045ea5190f9e73fe82d40f05d3da393f2d))

## [0.17.0](https://github.com/Autodesk/pgbelt/compare/v0.16.0...v0.17.0) (2026-04-02)


### Features

* add --exclude-user and --exclude-pattern flags to revoke-logins ([#911](https://github.com/Autodesk/pgbelt/issues/911)) ([6788f08](https://github.com/Autodesk/pgbelt/commit/6788f081590733d78bf2c10905f3bff8e54dcc32))
* add --json flag to all 16 async commands (STOPS-7492) ([#907](https://github.com/Autodesk/pgbelt/issues/907)) ([c1770ab](https://github.com/Autodesk/pgbelt/commit/c1770ab2c6b0482f4c6df1c98c06fa6ee3faf983))
* add Pydantic V2 models for --json output ([#903](https://github.com/Autodesk/pgbelt/issues/903)) ([49f233c](https://github.com/Autodesk/pgbelt/commit/49f233c651c198fcfa2f4eb1c21f6ab95dc9835b))
* wire --json output to rich Pydantic models (STOPS-7492) ([#909](https://github.com/Autodesk/pgbelt/issues/909)) ([bcb5f64](https://github.com/Autodesk/pgbelt/commit/bcb5f6497b016a2f815fe22a86b9ac33f0769822))


### Documentation

* update usage docs ([#908](https://github.com/Autodesk/pgbelt/issues/908)) ([e0d9254](https://github.com/Autodesk/pgbelt/commit/e0d92540691c2d256eab2c593a6ec99be6badacf))

## [0.16.0](https://github.com/Autodesk/pgbelt/compare/v0.15.0...v0.16.0) (2026-03-10)


### Features

* improved connectivity check ([#888](https://github.com/Autodesk/pgbelt/issues/888)) ([b9b6f10](https://github.com/Autodesk/pgbelt/commit/b9b6f10bcbb76d883b456fe4a537cab52b14ac51))


### Documentation

* update usage docs ([#889](https://github.com/Autodesk/pgbelt/issues/889)) ([2dbe63f](https://github.com/Autodesk/pgbelt/commit/2dbe63f9aa6cc0efa0e4d5947aac5759242ef735))

## [0.15.0](https://github.com/Autodesk/pgbelt/compare/v0.14.1...v0.15.0) (2026-02-13)


### Features

* teardown previous pgbelt artifacts either standalone or before setting up again ([#870](https://github.com/Autodesk/pgbelt/issues/870)) ([7aaa6f0](https://github.com/Autodesk/pgbelt/commit/7aaa6f08ddd22cea4ea6cb5b0db5a341be65af02))


### Bug Fixes

* better tablesample logic based on pg_class reltuples estimates ([#872](https://github.com/Autodesk/pgbelt/issues/872)) ([0299fa7](https://github.com/Autodesk/pgbelt/commit/0299fa7a99e2928f653a458c0ec28db2cb4a4e59))


### Documentation

* update usage docs ([#874](https://github.com/Autodesk/pgbelt/issues/874)) ([0885723](https://github.com/Autodesk/pgbelt/commit/08857233fcaea5f90796deb8138388c6149b50ca))

## [0.14.1](https://github.com/Autodesk/pgbelt/compare/v0.14.0...v0.14.1) (2026-02-13)


### Bug Fixes

* add failsafe to reset command in case SRC and DST are flipped in config.json ([#865](https://github.com/Autodesk/pgbelt/issues/865)) ([d21a63f](https://github.com/Autodesk/pgbelt/commit/d21a63f90df39dc6ec418891edaded519d2cee31))

## [0.14.0](https://github.com/Autodesk/pgbelt/compare/v0.13.0...v0.14.0) (2026-02-13)


### Features

* reset command to restart replication fresh [#561](https://github.com/Autodesk/pgbelt/issues/561) ([#862](https://github.com/Autodesk/pgbelt/issues/862)) ([b19b992](https://github.com/Autodesk/pgbelt/commit/b19b992239d16698048c25a6ff0b78e67ee619c7))

## [0.13.0](https://github.com/Autodesk/pgbelt/compare/v0.12.1...v0.13.0) (2026-02-13)


### Features

* pk-less dump and load -&gt; pipling the data now ([#859](https://github.com/Autodesk/pgbelt/issues/859)) ([5576bce](https://github.com/Autodesk/pgbelt/commit/5576bcef849cb22a0e86e2852d6c8d1803875d38))


### Bug Fixes

* go back to just pipe ([5576bce](https://github.com/Autodesk/pgbelt/commit/5576bcef849cb22a0e86e2852d6c8d1803875d38))
* sync-tables --table flag fix - type mismatch ([91dfcbb](https://github.com/Autodesk/pgbelt/commit/91dfcbb61e32c754b882cd3a8ea4e648b81d5468))
* sync-tables --table flag fix - type mismatch ([#861](https://github.com/Autodesk/pgbelt/issues/861)) ([91dfcbb](https://github.com/Autodesk/pgbelt/commit/91dfcbb61e32c754b882cd3a8ea4e648b81d5468))

## [0.12.1](https://github.com/Autodesk/pgbelt/compare/v0.12.0...v0.12.1) (2026-02-11)


### Bug Fixes

* ensure that foreign keys that depend on unique indexes are included in base schema ([#856](https://github.com/Autodesk/pgbelt/issues/856)) ([c180c48](https://github.com/Autodesk/pgbelt/commit/c180c48e385ae818eb9d7f3d131f3a33d290814d))

## [0.12.0](https://github.com/Autodesk/pgbelt/compare/v0.11.1...v0.12.0) (2026-02-11)


### Features

* feature for sync-sequences with stride post-cutover (when writes occur) ([#855](https://github.com/Autodesk/pgbelt/issues/855)) ([0469b3b](https://github.com/Autodesk/pgbelt/commit/0469b3b3602ee2442aed0f0dd22ef50b1f1c837e))
* feature for sync-sequences with stride post-cutover (when writes occurring) ([0469b3b](https://github.com/Autodesk/pgbelt/commit/0469b3b3602ee2442aed0f0dd22ef50b1f1c837e))


### Bug Fixes

* ensure sync-sequences cannot regress sequence values, also set to max PK values when PKs are detected ([#852](https://github.com/Autodesk/pgbelt/issues/852)) ([17ea084](https://github.com/Autodesk/pgbelt/commit/17ea084e9cf10ed3e8c188c4e03e4213337f91a7))

## [0.11.1](https://github.com/Autodesk/pgbelt/compare/v0.11.0...v0.11.1) (2026-02-08)


### Bug Fixes

* random validation optimization for bigger datasets ([#848](https://github.com/Autodesk/pgbelt/issues/848)) ([b31b7b7](https://github.com/Autodesk/pgbelt/commit/b31b7b79d41325568d34de0eeea2a06850695f16))

## [0.11.0](https://github.com/Autodesk/pgbelt/compare/v0.10.1...v0.11.0) (2026-02-06)


### Features

* schema diff command and fix for fragmented function/triggers ([#845](https://github.com/Autodesk/pgbelt/issues/845)) ([4d6cc69](https://github.com/Autodesk/pgbelt/commit/4d6cc699dca6599fb886d97a8e2e41f8e508eaed))

## [0.10.1](https://github.com/Autodesk/pgbelt/compare/v0.10.0...v0.10.1) (2026-02-05)


### Bug Fixes

* stopping triggers from running when load PK-less tables ([#843](https://github.com/Autodesk/pgbelt/issues/843)) ([bef6906](https://github.com/Autodesk/pgbelt/commit/bef690603ffae2fb5c5f94bc85a95c19b21323b8))

## [0.10.0](https://github.com/Autodesk/pgbelt/compare/v0.9.5...v0.10.0) (2026-02-04)


### Features

* connection monitoring ([#840](https://github.com/Autodesk/pgbelt/issues/840)) ([f431727](https://github.com/Autodesk/pgbelt/commit/f431727646ae02bdcdac45c9db4fb92859b9804c))

## [0.9.5](https://github.com/Autodesk/pgbelt/compare/v0.9.4...v0.9.5) (2026-02-04)


### Bug Fixes

* pg_dump straight to disk to not consume too much memory ([#838](https://github.com/Autodesk/pgbelt/issues/838)) ([737f719](https://github.com/Autodesk/pgbelt/commit/737f7190690a4bbf9b58c12133f4756e099fb511))

## [0.9.4](https://github.com/Autodesk/pgbelt/compare/v0.9.3...v0.9.4) (2026-02-04)


### Bug Fixes

* pk-less validation fix with escaped arrays ([#836](https://github.com/Autodesk/pgbelt/issues/836)) ([0869985](https://github.com/Autodesk/pgbelt/commit/08699855acb63864283a9f9ea7fd098f16b149bd))

## [0.9.3](https://github.com/Autodesk/pgbelt/compare/v0.9.2...v0.9.3) (2026-02-04)


### Bug Fixes

* validate-data now checks PK-less tables, validate on RANDOM rows explicitly, and PG17 SETs need to be removed ([#834](https://github.com/Autodesk/pgbelt/issues/834)) ([8eee20b](https://github.com/Autodesk/pgbelt/commit/8eee20bba33dd8445a984a06b108efe20fab5a78))

## [0.9.2](https://github.com/Autodesk/pgbelt/compare/v0.9.1...v0.9.2) (2026-02-02)


### Bug Fixes

* pushing up testing stuff ([c76868c](https://github.com/Autodesk/pgbelt/commit/c76868c0806a9a374abef749be2e0c26e840dca7))
* quoting issue on remove-contraints psql ([#830](https://github.com/Autodesk/pgbelt/issues/830)) ([dccc946](https://github.com/Autodesk/pgbelt/commit/dccc9461333c603f8d641a5f0a4f99bfa6a97fba))
* remove dst skip flag ([#828](https://github.com/Autodesk/pgbelt/issues/828)) ([2d03864](https://github.com/Autodesk/pgbelt/commit/2d0386466df726e3b6d6599eb25828282e28aa27))
* removing postgres 17 pg_dump incompatible commands [#826](https://github.com/Autodesk/pgbelt/issues/826) ([#827](https://github.com/Autodesk/pgbelt/issues/827)) ([aaf88ef](https://github.com/Autodesk/pgbelt/commit/aaf88ef863427117e2ad07b9cdf081b85f1174ed))
* undo stuff ([c76868c](https://github.com/Autodesk/pgbelt/commit/c76868c0806a9a374abef749be2e0c26e840dca7))
* undo stuff ([c76868c](https://github.com/Autodesk/pgbelt/commit/c76868c0806a9a374abef749be2e0c26e840dca7))
* undo stuff ([c76868c](https://github.com/Autodesk/pgbelt/commit/c76868c0806a9a374abef749be2e0c26e840dca7))
* undo stuff ([c76868c](https://github.com/Autodesk/pgbelt/commit/c76868c0806a9a374abef749be2e0c26e840dca7))

## [0.9.1](https://github.com/Autodesk/pgbelt/compare/v0.9.0...v0.9.1) (2026-01-20)


### Bug Fixes

* precheck extension fix by using same ordering [#815](https://github.com/Autodesk/pgbelt/issues/815) ([#816](https://github.com/Autodesk/pgbelt/issues/816)) ([e8b816a](https://github.com/Autodesk/pgbelt/commit/e8b816a265f5381bc0bd37573e975758895f8ec9))

## [0.9.0](https://github.com/Autodesk/pgbelt/compare/v0.8.3...v0.9.0) (2026-01-05)


### Features

* basing on Python 3.13 and fixing Postgres 17 pgdump issue ([#801](https://github.com/Autodesk/pgbelt/issues/801)) ([a184bc4](https://github.com/Autodesk/pgbelt/commit/a184bc4f2621b516e39964ef84daae2aed1a3280))


### Bug Fixes

* flake8 fixes ([#803](https://github.com/Autodesk/pgbelt/issues/803)) ([53cc971](https://github.com/Autodesk/pgbelt/commit/53cc9719122641f0d448d12e9b2ffaca2c3c41cd))

## [0.8.3](https://github.com/Autodesk/pgbelt/compare/v0.8.2...v0.8.3) (2025-02-03)


### Bug Fixes

* loggers were overwriting themselves on disk. Separated now [#673](https://github.com/Autodesk/pgbelt/issues/673) ([#674](https://github.com/Autodesk/pgbelt/issues/674)) ([f39c73d](https://github.com/Autodesk/pgbelt/commit/f39c73d5932604300d6859cdcc94562b86a4fc66))


### Documentation

* various updates ([#676](https://github.com/Autodesk/pgbelt/issues/676)) ([64f62dd](https://github.com/Autodesk/pgbelt/commit/64f62dd0d33cdb248e1d57d3e4f66cb307962fa2))

## [0.8.2](https://github.com/Autodesk/pgbelt/compare/v0.8.1...v0.8.2) (2025-01-06)


### Bug Fixes

* support for indexes with quotes in the name [#652](https://github.com/Autodesk/pgbelt/issues/652) ([#653](https://github.com/Autodesk/pgbelt/issues/653)) ([1b7d90c](https://github.com/Autodesk/pgbelt/commit/1b7d90cd13ca2e03d46a8f3c5b95599b35a8cac9))

## [0.8.1](https://github.com/Autodesk/pgbelt/compare/v0.8.0...v0.8.1) (2024-11-26)


### Bug Fixes

* remove dump-dst-indexes, useless and add 0 statement timeout to creating indexes ([#629](https://github.com/Autodesk/pgbelt/issues/629)) ([06285e9](https://github.com/Autodesk/pgbelt/commit/06285e9da801ac184ab54dee4ae3c49d61e49801))
* remove useless command (dump_constraints for dst dump...) ([#625](https://github.com/Autodesk/pgbelt/issues/625)) ([8a1f372](https://github.com/Autodesk/pgbelt/commit/8a1f3720d80f28742e9b628172551e5f297b24fb))
* remove-constraints errors if no NOT VALIDS involved ([#626](https://github.com/Autodesk/pgbelt/issues/626)) ([e3fc113](https://github.com/Autodesk/pgbelt/commit/e3fc11367fac8d4c0c15310a970cf35fe67e2cde))
* remove-indexes syntax error fix ([#630](https://github.com/Autodesk/pgbelt/issues/630)) ([4f779f9](https://github.com/Autodesk/pgbelt/commit/4f779f93d6fe4c39ce81bfb6f82e6767a174c963))

## [0.8.0](https://github.com/Autodesk/pgbelt/compare/v0.7.11...v0.8.0) (2024-11-19)


### Features

* run ANALYZE as part of create-indexes ([#612](https://github.com/Autodesk/pgbelt/issues/612)) ([29294ed](https://github.com/Autodesk/pgbelt/commit/29294ed9c4325ea0b5c699eda2398d4b46735e06))
* run ANALYZE as part of create-indexes [#611](https://github.com/Autodesk/pgbelt/issues/611) ([29294ed](https://github.com/Autodesk/pgbelt/commit/29294ed9c4325ea0b5c699eda2398d4b46735e06))


### Bug Fixes

* hide progress when reverse replication is running [#608](https://github.com/Autodesk/pgbelt/issues/608) ([#610](https://github.com/Autodesk/pgbelt/issues/610)) ([8f143a8](https://github.com/Autodesk/pgbelt/commit/8f143a868126ee613b0607659747f14f95b5fd17))
* run analyze without statement timeout ([#606](https://github.com/Autodesk/pgbelt/issues/606)) ([3bac10c](https://github.com/Autodesk/pgbelt/commit/3bac10c92f662b5c66145cde8245a1ac967130d7))
* sync command breakdown update and remove useless commands ([#622](https://github.com/Autodesk/pgbelt/issues/622)) ([558a28d](https://github.com/Autodesk/pgbelt/commit/558a28d0af3d577e0c6ecf5b06d431883b38fc2f))

## [0.7.11](https://github.com/Autodesk/pgbelt/compare/v0.7.10...v0.7.11) (2024-09-27)


### Bug Fixes

* accommodate Decimal NaN != Decimal NaN ([#573](https://github.com/Autodesk/pgbelt/issues/573)) ([3602266](https://github.com/Autodesk/pgbelt/commit/3602266ed1421dfe4efb5dabe8c9303e653f05d1))

## [0.7.10](https://github.com/Autodesk/pgbelt/compare/v0.7.9...v0.7.10) (2024-09-24)


### Bug Fixes

* add timestamps to logs DBAAS-92 ([#568](https://github.com/Autodesk/pgbelt/issues/568)) ([9c19378](https://github.com/Autodesk/pgbelt/commit/9c1937882343272e0e64887d2f57e9e5afa5eb6c))

## [0.7.9](https://github.com/Autodesk/pgbelt/compare/v0.7.8...v0.7.9) (2024-09-09)


### Bug Fixes

* support for capitals in column names ([#552](https://github.com/Autodesk/pgbelt/issues/552)) ([d0bea7b](https://github.com/Autodesk/pgbelt/commit/d0bea7b7c9e79664885cd2463d26e599b97472f9))

## [0.7.8](https://github.com/Autodesk/pgbelt/compare/v0.7.7...v0.7.8) (2024-09-09)


### Bug Fixes

* support for capital sequences and better sequence testing ([#550](https://github.com/Autodesk/pgbelt/issues/550)) ([48915e8](https://github.com/Autodesk/pgbelt/commit/48915e8efc55e9f48bb16fb25bdd1e7a2803cbd0))

## [0.7.7](https://github.com/Autodesk/pgbelt/compare/v0.7.6...v0.7.7) (2024-09-06)


### Bug Fixes

* support for capital letters in sequence names ([#548](https://github.com/Autodesk/pgbelt/issues/548)) ([885e234](https://github.com/Autodesk/pgbelt/commit/885e234e01becfac3eba2297d4618935760044b4))

## [0.7.6](https://github.com/Autodesk/pgbelt/compare/v0.7.5...v0.7.6) (2024-07-12)


### Bug Fixes

* support for dbs with no seqs, fixes [#515](https://github.com/Autodesk/pgbelt/issues/515) ([#516](https://github.com/Autodesk/pgbelt/issues/516)) ([5e9fe4c](https://github.com/Autodesk/pgbelt/commit/5e9fe4c8456c1a71f5440cba6e0d04c673d01f2d))

## [0.7.5](https://github.com/Autodesk/pgbelt/compare/v0.7.4...v0.7.5) (2024-07-10)


### Bug Fixes

* revoke-logins skips owner if owner is same as root [#509](https://github.com/Autodesk/pgbelt/issues/509) ([#510](https://github.com/Autodesk/pgbelt/issues/510)) ([ed7e758](https://github.com/Autodesk/pgbelt/commit/ed7e7588a710be696d857c86e46ec84e850dbff4))


### Documentation

* update quickstart and code comments to explain how to teardown properly ([#511](https://github.com/Autodesk/pgbelt/issues/511)) ([9f6a4a5](https://github.com/Autodesk/pgbelt/commit/9f6a4a593c4a20561b0efd5b0f112b7523288a53))

## [0.7.4](https://github.com/Autodesk/pgbelt/compare/v0.7.3...v0.7.4) (2024-04-08)


### Bug Fixes

* support for password special characters, fixes [#440](https://github.com/Autodesk/pgbelt/issues/440) ([#441](https://github.com/Autodesk/pgbelt/issues/441)) ([71b0f9d](https://github.com/Autodesk/pgbelt/commit/71b0f9d41add54967420c31ad86ac38b10ccdf2a))

## [0.7.3](https://github.com/Autodesk/pgbelt/compare/v0.7.2...v0.7.3) (2024-04-01)


### Bug Fixes

* actual table capitalization support - integration tests didn't actually have capitals inside the DBs ([99c78b7](https://github.com/Autodesk/pgbelt/commit/99c78b7dfb916ebf04d662c496ba62dc3dba839e))
* actual table capitalization support ([#436](https://github.com/Autodesk/pgbelt/issues/436)) ([99c78b7](https://github.com/Autodesk/pgbelt/commit/99c78b7dfb916ebf04d662c496ba62dc3dba839e))

## [0.7.2](https://github.com/Autodesk/pgbelt/compare/v0.7.1...v0.7.2) (2024-03-19)


### Bug Fixes

* support for table names with capitals ([#422](https://github.com/Autodesk/pgbelt/issues/422)) ([4512f2f](https://github.com/Autodesk/pgbelt/commit/4512f2f083cde6208ad344b61bd6e41e96745bf9))

## [0.7.1](https://github.com/Autodesk/pgbelt/compare/v0.7.0...v0.7.1) (2024-03-01)


### Bug Fixes

* various small fixes found from new integration testing ([#409](https://github.com/Autodesk/pgbelt/issues/409)) ([0309c56](https://github.com/Autodesk/pgbelt/commit/0309c5646c2d58e8d9c41299e4762a02c211f512))

## [0.7.0](https://github.com/Autodesk/pgbelt/compare/v0.6.2...v0.7.0) (2024-02-27)


### Features

* add percent progress to initializing status view ([#387](https://github.com/Autodesk/pgbelt/issues/387)) ([6139cfc](https://github.com/Autodesk/pgbelt/commit/6139cfc25d8ce4a272adf0587085455f136cdb66))
* handle exodus-style migrations ([#377](https://github.com/Autodesk/pgbelt/issues/377)) ([09c6887](https://github.com/Autodesk/pgbelt/commit/09c68878a4332698393956d5ee166134b84da8af))
* pgbelt now supports non-public schemas! ([#398](https://github.com/Autodesk/pgbelt/issues/398)) ([1f1fa87](https://github.com/Autodesk/pgbelt/commit/1f1fa87e6f884fd6ae16de7d032d4d79d24929ba))
* precheck now compares extensions of DBs ([#406](https://github.com/Autodesk/pgbelt/issues/406)) ([b74ce43](https://github.com/Autodesk/pgbelt/commit/b74ce438855ebf611672ccdfa7c0768fd4f6cd58))


### Bug Fixes

* sizes in status to should target config dataset instead of whole DB ([#395](https://github.com/Autodesk/pgbelt/issues/395)) ([80bf6ba](https://github.com/Autodesk/pgbelt/commit/80bf6bac8532ea57cd867597203392bf23d78f63))

## [0.6.2](https://github.com/Autodesk/pgbelt/compare/v0.6.1...v0.6.2) (2024-02-02)

### Bug Fixes

- stop using default replication set ([#371](https://github.com/Autodesk/pgbelt/issues/371)) ([cfa6276](https://github.com/Autodesk/pgbelt/commit/cfa62766c43c4f632582730339637be2f5021390))

## [0.6.1](https://github.com/Autodesk/pgbelt/compare/v0.6.0...v0.6.1) (2024-01-22)

### Bug Fixes

- pglogical teardown will now always revoke all from all tables from pglogical role ([#362](https://github.com/Autodesk/pgbelt/issues/362)) ([89e892c](https://github.com/Autodesk/pgbelt/commit/89e892c323ffda4bfbedd4d4a04ec612202cbe81))

## [0.6.0](https://github.com/Autodesk/pgbelt/compare/v0.5.4...v0.6.0) (2023-11-20)

### Features

- refactor Teardown Command due to DROP EXTENSION woes ([#326](https://github.com/Autodesk/pgbelt/issues/326)) ([5de6300](https://github.com/Autodesk/pgbelt/commit/5de6300d597f3e3f45dd03b83c286fcc07b1ced0))

## [0.5.4](https://github.com/Autodesk/pgbelt/compare/v0.5.3...v0.5.4) (2023-11-09)

### Bug Fixes

- bump pydantic from 1.10.13 to 2.4.2 ([#299](https://github.com/Autodesk/pgbelt/issues/299)) ([8597fcc](https://github.com/Autodesk/pgbelt/commit/8597fccca106606dd1513839bc23c170383f3f2b))

## [0.5.3](https://github.com/Autodesk/pgbelt/compare/v0.5.2...v0.5.3) (2023-11-09)

### Bug Fixes

- grant pglogical schema usage [#278](https://github.com/Autodesk/pgbelt/issues/278) ([#318](https://github.com/Autodesk/pgbelt/issues/318)) ([0de9290](https://github.com/Autodesk/pgbelt/commit/0de929074db26e5ca3d47ab9adfbf9bc3d055f0f))

## [0.5.2](https://github.com/Autodesk/pgbelt/compare/v0.5.1...v0.5.2) (2023-10-26)

### Bug Fixes

- remote.py error handling needs to shore up plugin error ([#311](https://github.com/Autodesk/pgbelt/issues/311)) ([b47b07f](https://github.com/Autodesk/pgbelt/commit/b47b07f6705b1c8548b67d17b69e5a29e2de5178))

## [0.5.1](https://github.com/Autodesk/pgbelt/compare/v0.5.0...v0.5.1) (2023-10-06)

### Bug Fixes

- index commands need to surface as CLI commands too ([#275](https://github.com/Autodesk/pgbelt/issues/275)) ([a8d6fae](https://github.com/Autodesk/pgbelt/commit/a8d6faef753d434a6883aac5797c2b0cb952e86a))

## [0.5.0](https://github.com/Autodesk/pgbelt/compare/v0.4.0...v0.5.0) (2023-10-06)

### Features

- stripping indexes and adding them later, and testing ([#273](https://github.com/Autodesk/pgbelt/issues/273)) ([c730e78](https://github.com/Autodesk/pgbelt/commit/c730e7852fdf40001633fd074b5aac4128a48af2))

### Bug Fixes

- precheck parameter value guidelines updated for [#267](https://github.com/Autodesk/pgbelt/issues/267) ([#268](https://github.com/Autodesk/pgbelt/issues/268)) ([e423929](https://github.com/Autodesk/pgbelt/commit/e42392993da1500ef564c3f6cc287f89531651e0))

## [0.4.0](https://github.com/Autodesk/pgbelt/compare/v0.3.0...v0.4.0) (2023-07-10)

### Features

- ability to not write logs to disk if needed ([#255](https://github.com/Autodesk/pgbelt/issues/255)) ([69469c0](https://github.com/Autodesk/pgbelt/commit/69469c0c16f1891992e7d15f4725369de3162cd7))

## [0.3.0](https://github.com/Autodesk/pgbelt/compare/v0.2.4...v0.3.0) (2023-06-29)

### Features

- check-connectivity command ([#253](https://github.com/Autodesk/pgbelt/issues/253)) ([6ebfff7](https://github.com/Autodesk/pgbelt/commit/6ebfff7a80573a1a33f1c54096fe300786e205c3))

## [0.2.4](https://github.com/Autodesk/pgbelt/compare/v0.2.3...v0.2.4) (2023-06-15)

### Bug Fixes

- allowing backwards compatibility down to python 3.9 ([#247](https://github.com/Autodesk/pgbelt/issues/247)) ([78b2fd8](https://github.com/Autodesk/pgbelt/commit/78b2fd8d05368f23ecd6c1ece223893bb424731c))

## [0.2.3](https://github.com/Autodesk/pgbelt/compare/v0.2.2...v0.2.3) (2023-05-04)

### Bug Fixes

- double quotes on table names ([#228](https://github.com/Autodesk/pgbelt/issues/228)) ([893773a](https://github.com/Autodesk/pgbelt/commit/893773aa113b719f32e4e5486e585c584499cd9e))

## [0.2.2](https://github.com/Autodesk/pgbelt/compare/v0.2.1...v0.2.2) (2023-05-02)

### Bug Fixes

- undo bump of virtualenv, back to 20.21.0 ([#223](https://github.com/Autodesk/pgbelt/issues/223)) ([01bfe6f](https://github.com/Autodesk/pgbelt/commit/01bfe6fc167df009d451ac83666f1075a4a0ae05))

## [0.2.1](https://github.com/Autodesk/pgbelt/compare/v0.2.0...v0.2.1) (2023-05-02)

### Bug Fixes

- typer doesn't support union types from python 3.11 ([#220](https://github.com/Autodesk/pgbelt/issues/220)) ([0315390](https://github.com/Autodesk/pgbelt/commit/03153909bcdf4e621b3e7c66aa5a99e55c9ceea4))

## [0.2.0](https://github.com/Autodesk/pgbelt/compare/v0.1.2...v0.2.0) (2023-04-28)

### Features

- update to python 3.11 ([#191](https://github.com/Autodesk/pgbelt/issues/191)) ([3c44681](https://github.com/Autodesk/pgbelt/commit/3c44681bfda3679bff10022eb9bfcb56fdd9e50a))

### Bug Fixes

- incorrect precheck command in quickstart.md ([#172](https://github.com/Autodesk/pgbelt/issues/172)) ([36ce96f](https://github.com/Autodesk/pgbelt/commit/36ce96feb6f5c98bcb3c7a0648a25e4f3b9ce655))
- no need to find and replace owners in schema ([#215](https://github.com/Autodesk/pgbelt/issues/215)) ([dfe1324](https://github.com/Autodesk/pgbelt/commit/dfe1324a56f57e75fa44dfe7196e104c34988695))

## [0.1.2](https://github.com/Autodesk/pgbelt/compare/v0.1.1...v0.1.2) (2022-10-03)

### Bug Fixes

- the analyze function should be run as root of a database for safest and least restriction [#87](https://github.com/Autodesk/pgbelt/issues/87) ([#90](https://github.com/Autodesk/pgbelt/issues/90)) ([81c5fde](https://github.com/Autodesk/pgbelt/commit/81c5fde8d1db4be797389a0ff361c00ee3329ab2))
- validator supposed to check 100 rows, not 1 ([#93](https://github.com/Autodesk/pgbelt/issues/93)) ([48122dc](https://github.com/Autodesk/pgbelt/commit/48122dca57b51b3f8114380840e510d70c75eaae))

## [0.1.1](https://github.com/Autodesk/pgbelt/compare/v0.1.0...v0.1.1) (2022-09-30)

### Documentation

- update README and quickstart now that pgbelt is on pypi ([#79](https://github.com/Autodesk/pgbelt/issues/79)) ([2a2d4c9](https://github.com/Autodesk/pgbelt/commit/2a2d4c91aaa8e961c2958df2f6150982b8b66c77))

## 0.1.0 (2022-09-02)

### Features

- convert to poetry ([07f9a10](https://github.com/Autodesk/pgbelt/commit/07f9a102aed7392e91dc7bffddb41e2bdf69eb52))
- fresh upload of pgbelt with GHA CI ([4df9896](https://github.com/Autodesk/pgbelt/commit/4df98960d662a14c99bb2c60ec80ba3c0317b22b))

### Bug Fixes

- ci move to poetry too ([979c988](https://github.com/Autodesk/pgbelt/commit/979c988666dea0705cecc19fdd7cf941f17f2d6b))
- dev setup in Makefile also installs precommit ([c27cb09](https://github.com/Autodesk/pgbelt/commit/c27cb09615b7a448f31ca07fb6cdab6fe8a10f0f))
- flake8 baited, placing ignore, it broke pydantic ([#17](https://github.com/Autodesk/pgbelt/issues/17)) ([560207d](https://github.com/Autodesk/pgbelt/commit/560207df79276ceece0d4df00221e748f2718648))
- need code of conduct for open-sourcing ([#58](https://github.com/Autodesk/pgbelt/issues/58)) ([4aede91](https://github.com/Autodesk/pgbelt/commit/4aede91a9c4344d3fcaa1972bc6b00cdf70f5ce6))
- pre-commit fixed and run ([d3e188b](https://github.com/Autodesk/pgbelt/commit/d3e188bc2b9641614e8e63a5011adecf4db511e2))
- pre-commit fixes and flake8 config ([#15](https://github.com/Autodesk/pgbelt/issues/15)) ([958afd0](https://github.com/Autodesk/pgbelt/commit/958afd04b5f542704b15809274d039d0accc3cbe))
- remove rando .git file ([#5](https://github.com/Autodesk/pgbelt/issues/5)) ([16d38fd](https://github.com/Autodesk/pgbelt/commit/16d38fd2a7c607552191444d69d0f02212aecfc9))
- remove random .git files ([35213a5](https://github.com/Autodesk/pgbelt/commit/35213a518ce4f3450f462aceb6d139b6379f4cc1))
- update black and fix ci poetry ([5a7a88b](https://github.com/Autodesk/pgbelt/commit/5a7a88beb4cac34a7c1e65f686f8cd0fd1f6ac50))
