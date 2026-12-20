package lab.comet;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.apache.comet.cloud.s3.CometS3CredentialContext;
import org.apache.comet.cloud.s3.CometS3CredentialProvider;
import org.apache.comet.cloud.s3.CometS3Credentials;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.aws.s3.VendedCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;

/**
 * Hands Comet's native Iceberg reader and writer the per-table credentials that the REST
 * catalog vends to Iceberg's S3FileIO, so native scans need no storage keys of their own.
 *
 * <p>Comet calls initialize() with a table's FileIO properties and getCredentialsForPath() per
 * request, reusing the answer until shortly before the expiry reported here. When the catalog
 * gives a credentials refresh endpoint, Iceberg's own VendedCredentialsProvider renews them;
 * otherwise the credentials from loadTable are used. With no vended credentials it fails
 * instead of falling back to some broader identity.
 *
 * <p>Enable with spark.sql.catalog.&lt;catalog&gt;.s3.comet.credential.provider.class. The
 * properties hold secrets: never log them.
 */
public final class VendedCredentialProvider implements CometS3CredentialProvider {
  private volatile Map<String, String> properties;
  private volatile VendedCredentialsProvider refreshing;

  @Override
  public void initialize(Map<String, String> fileIoProperties) {
    this.properties = new HashMap<>(fileIoProperties);
    if (fileIoProperties.get(VendedCredentialsProvider.URI) != null
        && fileIoProperties.get(CatalogProperties.URI) != null) {
      this.refreshing = VendedCredentialsProvider.create(this.properties);
    }
  }

  @Override
  public CometS3Credentials getCredentialsForPath(CometS3CredentialContext context) {
    VendedCredentialsProvider p = refreshing;
    if (p != null) {
      AwsCredentials c = p.resolveCredentials();
      if (c instanceof AwsSessionCredentials) {
        AwsSessionCredentials s = (AwsSessionCredentials) c;
        long expires = s.expirationTime().map(Instant::toEpochMilli).orElse(0L);
        return new CometS3Credentials(s.accessKeyId(), s.secretAccessKey(), s.sessionToken(), expires);
      }
      return new CometS3Credentials(c.accessKeyId(), c.secretAccessKey(), null, 0L);
    }
    Map<String, String> props = properties;
    String key = props == null ? null : props.get(S3FileIOProperties.ACCESS_KEY_ID);
    String secret = props == null ? null : props.get(S3FileIOProperties.SECRET_ACCESS_KEY);
    if (key == null || secret == null) {
      throw new IllegalStateException(
          "no vended S3 credentials for s3://" + context.getBucket() + "/" + context.getPath()
              + ": the catalog must vend them (X-Iceberg-Access-Delegation: vended-credentials)");
    }
    String expires = props.get(S3FileIOProperties.SESSION_TOKEN_EXPIRES_AT_MS);
    return new CometS3Credentials(
        key, secret, props.get(S3FileIOProperties.SESSION_TOKEN),
        expires == null ? 0L : Long.parseLong(expires));
  }

  @Override
  public void close() {
    VendedCredentialsProvider p = refreshing;
    if (p != null) {
      p.close();
    }
  }
}
