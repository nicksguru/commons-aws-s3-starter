# S3CloudFileStorageServiceImpl

`guru.nicks.commons.aws.s3.impl.S3CloudFileStorageServiceImpl` — module `aws-s3-starter`.

AWS S3-backed implementation of the `guru.nicks.commons.service.CloudFileStorageService` interface (from
`commons-utils`). Reach for it when file storage should live in S3: uploads stream through a spool file (constant
memory), SHA-256 checksums and user IDs travel in S3 object metadata, and object IDs are S3 URIs of the form
`s3://bucket/path/to/file`.

## Overview

- Implements the whole `CloudFileStorageService` contract: `save(...)`, `findByFilename(String)`,
  `findById(String)`, `getInputStream(String)`, `listFiles(String)`, `deleteById(String)` plus the throwing
  `getByFilename(String)` / `getById(String)` defaults.
- `save(...)` spools the stream to a temporary file while computing its SHA-256 checksum on the fly, so files of
  arbitrary size upload without being buffered in memory.
- `userId` and `checksum` are stored as S3 object metadata (keys `userId` and `checksum`, the
  `CloudFileStorageService.METADATA_USER_ID` / `METADATA_CHECKSUM` constants); extra caller metadata is attached as
  string key-value pairs.
- Missing objects (HTTP 404 / `NoSuchKey`) map to `guru.nicks.commons.exception.http.NotFoundException`; every other
  AWS error is rethrown as is, so permission or connectivity problems are not masked as 'not found'.
- `listFiles(String)` builds entries from the paginated listing response only — no extra HEAD request per object.
- Not auto-configured: wire it yourself as a bean around your `S3Client`.

## Quick Start

```java
import guru.nicks.commons.aws.s3.impl.S3CloudFileStorageServiceImpl;
import guru.nicks.commons.cloud.domain.CloudFile;
import guru.nicks.commons.service.CloudFileStorageService;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.ByteArrayInputStream;

@Configuration
public class S3StorageConfig {

    @Bean
    public CloudFileStorageService cloudFileStorageService(S3Client s3Client) {
        return new S3CloudFileStorageServiceImpl(s3Client);
    }
}
```

```java
// somewhere in a service, with CloudFileStorageService injected
CloudFile file = storage.save("user-123",
        new ByteArrayInputStream(content),
        "s3://my-bucket/reports/q1.pdf",
        MediaType.APPLICATION_PDF,
        Map.of("department", "finance"));

try (InputStream in = storage.getInputStream(file.getId())) {
    // stream the object without loading it fully into memory
}
```

## Examples

### Uploading a file with metadata

`filename` must be a valid S3 URI — the SDK's `S3Uri` parser extracts and validates bucket and key from it. The
`userId` (optional, may be `null` or blank) and all `metadata` entries (values converted with `toString()`, `null`
values dropped — S3 permits string values only) are attached to the S3 object; the computed SHA-256 checksum is added
automatically. The returned `CloudFile` comes from a HEAD request, so it already carries `userId`, `checksum`,
`contentType` and `size`.

```java
import guru.nicks.commons.cloud.domain.CloudFile;
import guru.nicks.commons.service.CloudFileStorageService;

import org.springframework.http.MediaType;

import java.io.InputStream;
import java.util.Map;

CloudFile saved = storage.save(null,
        inputStream,
        "s3://my-bucket/invoices/2026/inv-42.pdf",
        MediaType.APPLICATION_PDF,
        Map.of("invoiceNumber", "42"));
// saved.getId() == saved.getFilename() == "s3://my-bucket/invoices/2026/inv-42.pdf"
// saved.getChecksum() -> hex-encoded SHA-256 of the content
```

### Looking files up

`findById(String)` is an alias of `findByFilename(String)` — for S3 the object ID *is* the filename. Both return
`Optional.empty()` when S3 reports the object missing; the `getByFilename(String)` / `getById(String)` interface
defaults throw `NotFoundException` instead.

```java
import guru.nicks.commons.cloud.domain.CloudFile;
import guru.nicks.commons.exception.http.NotFoundException;

import java.util.Optional;

Optional<CloudFile> found = storage.findByFilename("s3://my-bucket/reports/q1.pdf");
CloudFile mustExist = storage.getByFilename("s3://my-bucket/reports/q1.pdf"); // throws NotFoundException if absent
```

### Reading content

`getInputStream(String)` returns the S3 object stream as is — no full in-memory download. Wrap it in try-with-resources.

```java
import guru.nicks.commons.exception.http.NotFoundException;

import java.io.InputStream;

try (InputStream in = storage.getInputStream("s3://my-bucket/reports/q1.pdf")) {
    byte[] pdf = in.readAllBytes();
}
```

### Listing a virtual directory

`listFiles(String)` accepts an S3 URI whose key is used as the listing prefix and paginates with
`listObjectsV2Paginator`, so huge buckets do not blow up memory. Entries carry `id`, `filename`, `lastModified` and
`size` only — the listing response has no `contentType`, `userId` or `checksum`; call `findByFilename(String)` when
you need them.

```java
import guru.nicks.commons.cloud.domain.CloudFile;

import java.util.List;

List<CloudFile> files = storage.listFiles("s3://my-bucket/reports/");
// -> one entry per key starting with 'reports/', contentType/userId/checksum are null
```

### Deleting

`deleteById(String)` deletes by S3 URI; deleting a non-existing object is not an error.

```java
storage.deleteById("s3://my-bucket/reports/q1.pdf");
```

## Notes

- **404 mapping only:** a HEAD/GET failure is translated to `NotFoundException` only when the status code is 404 or
  the error code is `NoSuchKey`. Everything else (missing permissions, throttling, connectivity) propagates unchanged.
- **Upload spooling:** content is written to a temporary file inside a lazily created, isolated owner-only spool
  directory (`rwx------`, files `rw-------` applied atomically at creation on POSIX filesystems; plain JDK defaults on
  Windows). The spool file is removed after upload even on failure; the checksum must be known before the upload
  starts because it travels in request metadata.
- **Validation:** a `null` stream, `null` content type, blank filename, or a failing input stream all raise
  `IllegalArgumentException` (stream failure is wrapped with its message).
- **Stream contract:** per the `CloudFileStorageService` Javadoc, the stream is always read fully to compute the
  checksum.
- **No auto-configuration:** this module registers no Spring beans — construct the impl around an `S3Client` bean
  (and expose it as `CloudFileStorageService`), as shown in Quick Start.

## See Also

- [Module README](../../../../../../../README.md)
- Cucumber tests: [S3CloudFileStorageService.feature](../../../../../../../src/test/resources/cucumber/S3CloudFileStorageService.feature)
