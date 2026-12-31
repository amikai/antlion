// A module of its own: the agent builds only with the patched packages of its
// extra directory, which would replace the AWS SDK of the other tests.
module github.com/amikai/antlion/test/upstream/ssm

go 1.27.5

replace (
	github.com/amikai/antlion => ../../../
	github.com/aws/aws-sdk-go-v2 => github.com/aws/amazon-ssm-agent/extra/aws-sdk-go-v2 v0.0.0-20261209200336-3f067584afc1
	github.com/aws/aws-sdk-go-v2/service/ssm => github.com/aws/amazon-ssm-agent/extra/aws-sdk-go-v2/service/ssm v0.0.0-20261209200336-3f067584afc1
	github.com/nightlyone/lockfile => github.com/aws/amazon-ssm-agent/extra/lockfile v0.0.0-20261209200336-3f067584afc1
)

require (
	github.com/amikai/antlion v0.0.0-00010101000000-000000000000
	github.com/aws/amazon-ssm-agent v0.0.0-20261209200336-3f067584afc1
	github.com/google/uuid v1.6.0
	github.com/gorilla/websocket v1.5.3
	github.com/stretchr/testify v1.11.1
)

require (
	github.com/Jeffail/gabs v1.0.0 // indirect
	github.com/Workiva/go-datastructures v1.0.53 // indirect
	github.com/aws/aws-sdk-go-v2 v1.41.5 // indirect
	github.com/aws/aws-sdk-go-v2/config v1.31.7 // indirect
	github.com/aws/aws-sdk-go-v2/credentials v1.18.11 // indirect
	github.com/aws/aws-sdk-go-v2/feature/ec2/imds v1.18.7 // indirect
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.4.21 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.7.21 // indirect
	github.com/aws/aws-sdk-go-v2/internal/ini v1.8.3 // indirect
	github.com/aws/aws-sdk-go-v2/service/cloudwatch v1.51.1 // indirect
	github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs v1.65.0 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.7 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/presigned-url v1.13.21 // indirect
	github.com/aws/aws-sdk-go-v2/service/kms v1.45.6 // indirect
	github.com/aws/aws-sdk-go-v2/service/ssm v1.60.0 // indirect
	github.com/aws/aws-sdk-go-v2/service/sso v1.29.2 // indirect
	github.com/aws/aws-sdk-go-v2/service/ssooidc v1.34.3 // indirect
	github.com/aws/aws-sdk-go-v2/service/sts v1.38.3 // indirect
	github.com/aws/smithy-go v1.24.2 // indirect
	github.com/carlescere/scheduler v0.0.0-20150615230211-9b78eac89dfb // indirect
	github.com/cenkalti/backoff/v4 v4.0.2 // indirect
	github.com/cihub/seelog v0.0.0-20170130134532-f561c5e57575 // indirect
	github.com/coreos/go-semver v0.2.0 // indirect
	github.com/davecgh/go-spew v1.1.1 // indirect
	github.com/digitalocean/go-smbios v0.0.0-20180907143718-390a4f403a8e // indirect
	github.com/fsnotify/fsnotify v1.5.1 // indirect
	github.com/go-ole/go-ole v1.3.0 // indirect
	github.com/google/go-cmp v0.7.0 // indirect
	github.com/gopherjs/gopherjs v1.21.1 // indirect
	github.com/hectane/go-acl v0.0.0-20151103031024-7f56832555fc // indirect
	github.com/jtolds/gls v4.20.0+incompatible // indirect
	github.com/pmezard/go-difflib v1.0.0 // indirect
	github.com/smarty/assertions v1.16.0 // indirect
	github.com/stretchr/objx v0.5.2 // indirect
	github.com/yusufpapurcu/wmi v1.2.4 // indirect
	golang.org/x/sync v0.21.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	gopkg.in/ini.v1 v1.62.0 // indirect
	gopkg.in/yaml.v2 v2.4.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)
