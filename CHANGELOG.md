# CHANGELOG

<!-- version list -->

## v1.20.0 (2026-12-16)

### Bug Fixes

- **docker**: Configure MinIO networking and restart policy
  ([`abd377f`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/abd377f2053a1c888d1e5a965d4dee6343550fde))

- **docker**: Pre-warm Ivy JARs and import Java CA certificates in Airflow image
  ([`7affbc9`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/7affbc974ca6122f2a694622d82a0e0d6ea5ff68))

### Chores

- Reformatted
  ([`706b790`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/706b790af4d85c0ba62efad3398f12ba0dca3b68))

- Uv.lock sync in version 1.19.0
  ([`caa9734`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/caa9734df1cbf6755a44a5749d33eea6f4a9c24a))

- **docker**: Add jar maven, ivy5.2, java certificates for airflow
  ([`537d7cf`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/537d7cf2e660d7fb36df1225ab3a818290c2d814))

### Documentation

- Add NumPy docstrings and sync Data Contract and README with Phase 3-5
  ([`bdfc1cd`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/bdfc1cd7011e1b3f50de07e8c64c2ab352bb72c5))

### Features

- **airflow**: Complete recon_pipelines DAG with parallel Silver, UC sync, and dbt build
  ([`374d79a`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/374d79ac054263f543a6a4f03f3fe4c06da793db))

### Performance Improvements

- **airflow**: Serialize local Spark tasks via spark_local pool and scope Bronze partitions
  ([`dedf7a1`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/dedf7a1a7d15943f4b8fb381af3924cc1ed68c3f))

- **airflow**: Slim Airflow services, add memory limits, and configure spark_local pool
  ([`a02ff61`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/a02ff61cc6b081708b4a6fd5d3fce2099e4f7a5a))

- **spark**: Tune local SparkSession and load pre-baked JARs without Ivy
  ([`fab1490`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/fab1490bbaf75956401203c860931de29d7e9cc7))

### Testing

- **airflow**: Add DAG integrity and Databricks SQL helper unit tests
  ([`e0ca2ae`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/e0ca2aed1ad762e556ec6a414a6a93c03c7635bc))


## v1.19.0 (2026-12-14)

### Chores

- **airflow**: Add custom Dockerfile, Docker Compose, and ignore rules
  ([`e07713d`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/e07713d9fd75c7cff3c871a15c751026a599a83d))

- **airflow**: Add WIP recon_pipelines DAG scaffold
  ([`835b40d`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/835b40d9785d1e2cdb9ed5c59bb72429837ac8be))

### Features

- **dbt**: Discrepancyy audit
  ([`f6e08b3`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/f6e08b379d71bed171cb53cdb604a74774c9bff6))

### Testing

- **dbt**: Testing marts
  ([`b999074`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/b9990742b37a1670faa558dae3f36dcc10ef0f8a))


## v1.18.0 (2026-12-11)

### Chores

- Sync in uvlock into 1.17.0
  ([`26d6a70`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/26d6a70ba685b7880a1c0bc7116a0d76a6121257))

- **deps**: Add sqlfluff dev dependency and tidy dbt_project.yml
  ([`779c915`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/779c915ac3078f18991825985fa8638ed5e5268c))

### Features

- **dbt**: Add intermediatte webhook and schema
  ([`08db24f`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/08db24f973d1d52a7c8b18f3130fb1aa98f7f146))

- **dbt**: Add snap_transaction_status SCD Type 2 snapshot
  ([`56bb377`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/56bb377d74d83a66398876ccdbc1effef3305e5d))

- **dbt**: Implement fct_reconciliation gold mart model
  ([`8f725ed`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/8f725ed13bb99495cb8c85be007ba2abdd866ded))


## v1.17.0 (2026-12-10)

### Features

- **data_gen**: Randomize initial webhook attempt status
  ([`4c5d7d9`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/4c5d7d9e55bdffc6f441ec542566c5adee625d1c))

- **dbt**: Add staging models and _staging_schema.yml data tests
  ([`095a71b`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/095a71bbf06cc67242764fae54b59abb489ebeb3))


## v1.16.0 (2026-12-10)

### Chores

- Add dbt configuration and seeds
  ([`c2b6467`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/c2b646712b88a539b872afe739ac15a84fc80a4a))

- Add dbt-databricks dependencies and sync in uv.lock
  ([`7b997ed`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/7b997edbc596691d088a31619b1c807541bd8b2b))

- Add fx_rates data into seeds
  ([`dc21aa1`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/dc21aa17563f3bc503ea419d1c562348003aec88))

- Update .env.example and .gitignore for dbt and spark artifacts
  ([`66e5abe`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/66e5abe7a16dc7e8ee6cddabbf3074e03aaeb32d))

- **config**: Add silver path dedicated for webhooks and settlements
  ([`9be8594`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/9be85949cee5659bf4384dd24b313d84af03593e))

- **dbt**: Add profiles.yml.example template
  ([`b8b16ac`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/b8b16ac224cf5d526266dffb51f59d04484ee828))

- **vscode**: Update workspace settings
  ([`c58ad1d`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/c58ad1d3b9e2c140f470502249be69c000cb9f0d))

### Features

- **dbt**: Add staging _sources.yml schema and data tests
  ([`94350e6`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/94350e61483948c7cc7ae423bd1bcd0b07b44267))

### Refactoring

- **config**: Harden env fallbacks and enforce 9-key silver path parity
  ([`8b94ff8`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/8b94ff83d3fefb76e12ad6785f1d5a3e39efd528))

### Testing

- **config**: Update databricks silver paths and reload coverage
  ([`3da3560`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/3da3560ad5e422e4d9de70ceb6faed2e5e98769e))

- **config**: Verify hardened env fallbacks, validation, and path parity
  ([`228e1d3`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/228e1d3123cf8d7c67055f14ed8df6856a6dffb1))


## v1.15.0 (2026-12-09)

### Chores

- Sync in uv.lock into 1.14.0 and restructuting folders
  ([`bbef58d`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/bbef58d141543f8b6e0c8e37c9ce5b8953f3af2c))

### Features

- **config**: Add quarantine and checkpoint storage paths
  ([`476f1d8`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/476f1d8336e911f04549f0d3dce22fe5d3eaf913))

### Testing

- **config**: Cover quarantine, checkpoint, and module reload scenarios
  ([`a439c7a`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/a439c7a0202cd77db609cde3d4f70367b23db1ac))


## v1.14.0 (2026-12-08)

### Chores

- Uv.lock sync in to version 1.13.0
  ([`0fbb9f8`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/0fbb9f83f15e18777e7dbbb117802f9457a6300d))

- **silver**: Reafctoring and add condition if quarantine is empty
  ([`d549753`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/d549753bdfd65109d35d84d1d764586288e96ae6))

### Documentation

- **silver**: Add docstring numpy cnvention
  ([`7c90c4e`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/7c90c4e7704ca048a2a907d6a65c0f80574a249b))

### Features

- **silver**: Orchestrator function to process bronze into silver
  ([`8bb328b`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/8bb328befb0fdc6a9133ef61304ad04960517710))

### Testing

- **silver**: Data uploaded is idempotent
  ([`f8d2470`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/f8d2470ac9502c03bde6a58284a89167cb57c80d))

- **silver**: Keep latest settlement per transaction id
  ([`cf2ad4c`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/cf2ad4cfcb833310b2c012d45ab5b33d3f8aa750))

- **silver**: Preserves schema and empty df for settlements
  ([`86142da`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/86142da52a8e1cd357ecb2fb7fcdf9de3012d0a6))

- **silver**: Reject invalid currency and fx_rates
  ([`ec01b5a`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/ec01b5ada7e726695e651789c4cad0c7c07d575f))

- **silver**: Reject multiple reason and empty df
  ([`70e58b4`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/70e58b430b80a211b40d94e8f7018096260f04b9))

- **silver**: Removes exact duplicates in settlements
  ([`4297bbf`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/4297bbf1398789ca12baf247cf1079e3de080bf5))

- **silver**: Run settlement can routes corrupt csv to quarantine
  ([`a17eb61`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/a17eb615017c8872cea662156379a59597434efe))

- **silver**: Run settlements can separate valid and quarantine
  ([`dcd3233`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/dcd3233232b4e7577c25bb306038975565cbe5ee))

- **silver**: Settlement delta creates initial table
  ([`d1d7f75`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/d1d7f75ed1ffed7eade543c97afe65a75ac72bd1))

- **silver**: Settlement delta updates newer and ignore stale ( outdated)
  ([`e1b808f`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/e1b808f6f9411efc82b8a4d5134c50ab517c2dce))

- **silver**: Settlements ilver delta iignores empty df
  ([`405f004`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/405f004925660f342fa387aa2eb8db028e9a22bb))

- **silver**: Settlements rejects invalid amoutn and mismatch amount
  ([`3aa38ae`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/3aa38ae52ca93382b5baa43628a28893812cba73))


## v1.13.0 (2026-12-05)

### Bug Fixes

- **silver**: Wrong synctax
  ([`6cb296d`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/6cb296d4fa784600f2a415c43e512fce196b9a83))

### Chores

- Uv.lock sync into version 1.12.1
  ([`c40aa40`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/c40aa40acd259f07b4a16b060f5887e51e40b669))

### Features

- **silver**: Dlq separate normal df and anomaly df
  ([`14ff140`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/14ff1405aedc5cc047e6da001562f3e4eef66f45))

### Testing

- **silver**: Can reject missing ids
  ([`7982924`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/7982924d4b21b49e0b6de1a393461c8496ac21cd))

- **silver**: Rejects invalid date
  ([`84cdc88`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/84cdc88faec460b60f385ade236aa2a29f8e4fc0))

- **silver**: Settlements can separate valid and malformed csv into separate df
  ([`1fcfef4`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/1fcfef4191fe352cd2be9188a04c8b119fe7eec1))


## v1.12.1 (2026-12-04)

### Bug Fixes

- **silver**: Using try_cast for vulnarable datatypes
  ([`2275647`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/22756476418e6452a91f75d072748a76a9372476))

### Chores

- Sync in uv. lock into version 1.12.0
  ([`37213c0`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/37213c02a36ca725cb2fbf1ec946ad2c0d98f58f))

### Testing

- **silver**: Schema and null boundary for settlements
  ([`e610e69`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/e610e690a13290b478735720853ac4ddb83a0296))

- **silver**: Settlements preserves corrupt record when present
  ([`f071a67`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/f071a6765a3d864201be8e16676ffb014aea6306))


## v1.12.0 (2026-12-03)

### Bug Fixes

- **silver**: .alias in the end
  ([`946304a`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/946304abda29e13f2eb8338a64642609e92f92b3))

- **silver**: Wrong cast
  ([`906825d`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/906825d25a76ddab7bb1d15c2dbd4a335058fa8b))

### Chores

- Add supported currency
  ([`6502fd9`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/6502fd93c8225e436f9ef9917e0613c1cc0f6685))

- Uv.lock sync in version 1.11.0
  ([`23079b0`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/23079b0b1377311461f711af586d476e3b107c8f))

### Features

- **silver**: Cast and clean settlements
  ([`93ac92a`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/93ac92a3765c610178aaa74e2baa39b8159fafec))

### Testing

- **silver**: Appliest watermark an preserves latest state only
  ([`a311f43`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/a311f43dd36f03a1127352102d3f4c9a76d2975c))

- **silver**: Silver can handle into quarantine dir
  ([`485d966`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/485d966907ea4ee50d5d48524f23fdaed1624d29))

- **silver**: Test incremental checkpoint
  ([`784e843`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/784e843ae6be71109b7293781d13298e1aaa99c5))


## v1.11.0 (2026-12-02)

### Bug Fixes

- **silver**: Quarantined be save into path
  ([`45f7a90`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/45f7a9095a10efa4a009cce9c7cef48fb1650cb0))

### Chores

- **silver**: Sync in uv.lock version into 1.10.0
  ([`796a84b`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/796a84b08a3c78290d21a4c32438ebd12a3b2c3e))

### Documentation

- **readme**: Update progress and function spec
  ([`a2ea9a5`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/a2ea9a56d2be177fde7fb3870c0ce0bbb023109d))

### Features

- **silver**: Run webhooks from bronze to silver(running and orchestrate every function for webhook)
  to transform into silver
  ([`39f316a`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/39f316af1194a43b42527b4dd1df86b26ac4b12d))

### Testing

- **silver**: Test splits silver and quarantine
  ([`de6b326`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/de6b326fbc7083b73f539762bf44a615642daeb5))


## v1.10.0 (2026-12-01)

### Chores

- Sync uv.lock
  ([`7b885a3`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/7b885a3f65742311a9c6df0c698a9a713cf52ba9))

### Documentation

- **silver**: Add numpy docstring for upsert_webhooks_to_silver_delta
  ([`85ba4d9`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/85ba4d9a0d65d7f7e2d2b56a15a4c99c020b9e13))

### Features

- **data-gen**: Add lazy stream generators for webhooks and settlements
  ([`e1deee3`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/e1deee36f56f65c77afb16502b409b7e475e15be))

- **ingestion**: Add exponential backoff retry and rate limiting to storage uploader
  ([`1c65f2b`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/1c65f2bdac24519b042cf788af5c16eca41cc813))

- **silver**: Update and insert to delta lake silver
  ([`8e2ccaf`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/8e2ccafe087bd35cf2f1a4895b2dbd0e1b9e15d3))

### Refactoring

- **silver**: Clean up constants and quarantine drop logic in webhooks job
  ([`f339408`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/f339408bb4deecdd071628c5576481e07547fc8e))

- **silver**: Testing if column rank dropped
  ([`10ccb84`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/10ccb84cb8fe440920f5519614e024491627a3ff))

- **tests**: Upgrade generator, ingestion, runner, and spark session tests
  ([`5b28f4c`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/5b28f4cbef6e9e6fae774c3045165749c17533cc))

### Testing

- **silver**: Add delta upsert, missing timestamp, and invalid event id tests
  ([`bf5d5f2`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/bf5d5f26564b8dea5685b0c499fbc9913bd4faf9))


## v1.9.0 (2026-12-01)

### Chores

- Add test coverage dependencies as dev tool
  ([`0230554`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/0230554c2ca1653b51154dd407a1c8928b61e7b8))

- Fix un sorted
  ([`6652dda`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/6652ddad285c39771aa8066240554de731d026cc))

- Uv.lock sync to version 1.8.1
  ([`99221e3`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/99221e35b3fe933e8996f77b0c625578ec9242f2))

### Documentation

- **silver**: Add docstring for silver function in webhooks
  ([`5b99ee3`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/5b99ee3cc1467302e2065db5cd1b5067ff687502))

- **silver**: Update data contract quarantine rules to match obsidian
  ([`0b08701`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/0b087017e359c9e773abb518f48aab5cdb9e1992))

### Features

- **silver**: Deduplicate_webhooks
  ([`cbb3a6f`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/cbb3a6f84a9bc212df8f81a3e28622518f6a9ea2))

### Testing

- **silver**: Testing deduplicate function removing exact dupllicates
  ([`6da461c`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/6da461c344bece3a3243742b57a6d3f9cee1b300))

- **silver**: Testing if only keeps distinct transactions
  ([`e3942a9`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/e3942a92b9cbf101f24992c51aacb1428a904e30))

- **silver**: Testing quarentined can be empty quarentined_df when no anomalies or invalids
  ([`4fac411`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/4fac4113ddcdf97e9f6e36bdc105935a148ce66d))

- **silver**: Tetsing wether it kept the latest status by timestamp
  ([`44c2272`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/44c2272d1d43e7292f5489aca29a8f382eb8f965))


## v1.8.1 (2026-11-27)

### Bug Fixes

- **silver**: Labelling for event id
  ([`7398c94`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/7398c9447f4585548310d420b9096c57705b1b43))

### Testing

- **silver**: Test and validate splist and corrupt record exist
  ([`9fc531e`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/9fc531e8147aad69c8c082a8a448fcd7421361d8))

- **silver**: Testing reject missing id for transaction_id
  ([`df871fe`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/df871feb506234536634cc62a547e642df5bf22f))

- **silver**: Testing rejection of multiple invalids data
  ([`648b8ac`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/648b8ac7db3013ba6c9b38a499c468ccbf3cd67a))

- **silver**: Testing rejects invalid input for amounts
  ([`9470397`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/947039769bf4c8a7afc795de355c5bc266f032a5))


## v1.8.0 (2026-11-25)

### Documentation

- **tests**: Add docstrings to spark job runner and spark session tests
  ([`21be700`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/21be7008dbd8a25088b1d6fb526fd7eaa46203d5))

### Features

- **silver**: Add quarantine_invalid_webhooks function
  ([`088708f`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/088708f0f67b3966f952fdcd23bc59d9f007ff2e))

### Refactoring

- Trimming code lines and include corrupt colum inside dataframe for quarantined function
  ([`e363e5e`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/e363e5eeea483b58ba349f3b05d1ba28d4cc3162))

### Testing

- **generator,ingestion**: Add boundary and edge-case unit tests
  ([`c32f9ab`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/c32f9abfa55f11cc96762e15e480a4c91a43f803))

- **smoke**: Add unit tests for ingestion smoke test script
  ([`fbaa8ff`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/fbaa8ff7181f070b518fcf2d7358deec35dfecfc))

- **spark**: Add session fixture and bronze-to-silver webhook transformation tests
  ([`a4f3b85`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/a4f3b85040199976b14b3853ca17293f8dc2bd1d))


## v1.7.1 (2026-11-11)

### Bug Fixes

- **runner**: Resolve relative S3 keys for custom buckets and validate ENV_MODE
  ([`2a4f4f3`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/2a4f4f33b88071c9d2a911d7e8c47822c3e49bd6))

### Chores

- **env**: Remove spaces around equals signs in .env.example
  ([`5d9578a`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/5d9578a1a4b5cc622e4e4b045ef3e43e8e9e868a))

### Refactoring

- **smoke**: Simplify clean_up flag check and fix docstring
  ([`188219b`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/188219bcbbc9bb9cfa509f3d1c4ac1e1d1c1543a))


## v1.7.0 (2026-11-11)

### Documentation

- Change naming
  ([`5384390`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/53843900039345909e1c298ee5b5ea8a284cfdbf))

### Features

- Flatten and cast webhook function
  ([`574f196`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/574f196d6c29fdad6f2bd1146ccd3f59f8400d7d))


## v1.6.0 (2026-11-10)

### Chores

- Add removng data after test and removing moto form dev dependencies
  ([`01f3ce1`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/01f3ce1de192eb3bb08234731efc0bba270a431c))

### Features

- **smoke**: Add bronze ingestion smoke test script
  ([`7245d51`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/7245d51a879b98d163f598f6356b819b4997df10))


## v1.5.0 (2026-11-10)

### Chores

- Reformatting using ruff
  ([`114f286`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/114f286b241257418259f0a012aba94f9a69e06f))

### Documentation

- Doc string for new function
  ([`4f2458e`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/4f2458e271765d79d02b182a3645f2fa22e3e115))

- Update databricks volume path and test command in readme
  ([`6bb1c19`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/6bb1c1940f89917b6bdf04113970b24f58868d81))

### Features

- Add databricks mode compatibility to spark ingestion runner
  ([`2d7d3b6`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/2d7d3b6a626afc6a756bc48d534c0707d6f1a17f))

- Align upload_file_to_volume signature with config defaults
  ([`de58903`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/de5890323061a658742e8d3a7eece6c234b7242a))

### Refactoring

- Clean comment slop and isolate hive partition tests
  ([`d1894e2`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/d1894e25ebb275aa6216d982552f041e086590a6))


## v1.4.0 (2026-11-09)

### Features

- Storage upload to databricks
  ([`9c613cf`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/9c613cf19dc953d65cf68c9fd0050446e457853d))


## v1.3.2 (2026-11-09)

### Bug Fixes

- Align bronze paths, directory names, currency constants, and anomaly calculation
  ([`99df3c0`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/99df3c0b8722292fe9bac36e2fb6a2419ef68c24))

- Base path for databricks
  ([`f610c83`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/f610c833b2892776ac0c2823122dcb2e5889f088))

### Testing

- Manual testing for generation and ingestion jobs
  ([`e6c3ee3`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/e6c3ee3560d499ffec797a57d6fed391a1450a64))


## v1.3.1 (2026-11-09)

### Bug Fixes

- Formatting
  ([`0efb81a`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/0efb81abc68a36f888326079c487c13d76d58c78))

### Documentation

- Updating docs with numpy docstring
  ([`148518b`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/148518b3015322ba7dc514277ca2b5b7bc798d31))


## v1.3.0 (2026-11-07)

### Chores

- Ignore pytest and ruff cache
  ([`f34b08c`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/f34b08cb95f2b1d23e606449531d7fa822b5cddf))

### Documentation

- Fix error in math docs
  ([`f09191f`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/f09191f4212983f2dbd6a4fa1549c563b250116f))

- Update readme.md and docstring for every module
  ([`523d08f`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/523d08f57d17b42b6d8077ae4e6b735908f2768f))

### Features

- Spark jobs for running generation data and ingestion
  ([`e8b727a`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/e8b727a810d10506dfdaad7525c5e54fb74c2193))


## v1.2.0 (2026-11-06)

### Chores

- Add boto3 stubs as dev dependencies
  ([`d09e36f`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/d09e36f7247d5c6172739420ebb3111f18f27631))

### Features

- Ensure_bucket_exist function
  ([`3a74b6a`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/3a74b6a70c301e4e3308496bcacf021196689eb9))

- Upload file to bucket function
  ([`3f17e36`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/3f17e3615ec9ea061488c5225a03e2c00a478a95))

### Testing

- Fix test for file upload
  ([`81e3f93`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/81e3f9302e243fd731c2501a232cc5a49470a272))

- Test fcase for upload file to bucket and refactor test for ensure bucket funcntion
  ([`7ae9baa`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/7ae9baa926be9064fab37ebafc042abe55f78e74))


## v1.1.0 (2026-11-05)

### Bug Fixes

- Commented indentation error
  ([`cde3487`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/cde34876769175139c3aa038d31f6198e789fecd))

- Format
  ([`8e6ec2b`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/8e6ec2b6da82519079f30a0511a1d363a69c38f0))

- Format and lint ruff
  ([`eeb5d0e`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/eeb5d0e10e3fea4c4c9698afdebd21d616e3cc53))

- Ruff lint
  ([`ca2e1aa`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/ca2e1aa1809fab054093f0de5e4fc0a182601294))

- Test function not used yet
  ([`97aacc3`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/97aacc3f158e1e6cea7a3fbd45470887cca17467))

### Chores

- Add denpendencies for using moto for testing
  ([`4e8c9d3`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/4e8c9d38d53ee4951ea6c5ccf18548d5cd9c9f5f))

- Add dependencies for moto[s3]
  ([`320e119`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/320e119ef45c9810bf6e37865b82e3a573bf5550))

- Add init py in spark jobs
  ([`c2be503`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/c2be503dbd9d953d1cc5d8dc630fa4e3b5d02fd8))

- Deleting gitkeep
  ([`0730436`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/073043602b482b64bd6eac5f98bea34b53dcdec7))

### Features

- Function to get client
  ([`b244e5f`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/b244e5f2c981da5f4f3d59602ba06bdba03f6134))

### Testing

- Function to validate get client using configurations
  ([`522a044`](https://github.com/hmnty11/Payment-gateway-Settlement-reconciliation-engine/commit/522a0442792a0eccd6c25d0777482576eeec4f99))


## v1.0.0 (2026-11-04)

- Initial Release
