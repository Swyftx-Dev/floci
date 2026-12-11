package com.floci.test;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.iam.IamClient;
import software.amazon.awssdk.services.iam.model.CreateRoleRequest;
import software.amazon.awssdk.services.iam.model.PutRolePolicyRequest;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.ObjectLockMode;
import software.amazon.awssdk.services.s3.model.PutBucketPolicyRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.PresignedPutObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PutObjectPresignRequest;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.Credentials;

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A bucket policy with NotResource Denies, Object Lock condition keys and aws:PrincipalArn
 * conditions, called by same-account assumed roles. Needs
 * {@code floci.services.iam.enforcement-enabled=true}; skipped otherwise.
 */
@DisplayName("S3 bucket policy enforcement")
class S3BucketPolicyEnforcementCompatibilityTest {

    private static final String ACCOUNT = "000000000000";
    private static final String BUCKET = TestFixtures.uniqueName("sdk-s3-bp-lock");
    private static final String OPEN_BUCKET = TestFixtures.uniqueName("sdk-s3-bp-open");
    private static final String ROLE_A = TestFixtures.uniqueName("bp-writer");
    private static final String ROLE_B = TestFixtures.uniqueName("bp-pending");
    private static final String ROLE_C = TestFixtures.uniqueName("bp-other");
    private static final String PENDING_KEY = "pending/from-b.txt";
    private static final String FINAL_KEY = "final/from-a.txt";

    private static IamClient iam;
    private static StsClient sts;
    private static S3Client admin;
    private static Credentials credsA;
    private static Credentials credsB;
    private static Credentials credsC;
    private static S3Client s3A;
    private static S3Client s3B;
    private static S3Client s3C;
    private static String finalVersionId;
    private static boolean enforcementEnabled;

    @BeforeAll
    static void setup() {
        iam = TestFixtures.iamClient();
        sts = TestFixtures.stsClient();
        admin = TestFixtures.s3Client();

        String roleA = createRole(ROLE_A);
        String roleB = createRole(ROLE_B);
        String roleC = createRole(ROLE_C);

        credsC = assume(roleC);
        try (S3Client probe = s3With(credsC)) {
            probe.listBuckets();
            enforcementEnabled = false;
        } catch (S3Exception e) {
            enforcementEnabled = e.statusCode() == 403;
        }
        if (!enforcementEnabled) {
            return;
        }

        for (String role : List.of(ROLE_A, ROLE_B, ROLE_C)) {
            iam.putRolePolicy(PutRolePolicyRequest.builder().roleName(role).policyName("s3-all")
                    .policyDocument("""
                            {"Version":"2012-10-17","Statement":[
                              {"Effect":"Allow","Action":"s3:*","Resource":"*"}]}""")
                    .build());
        }

        admin.createBucket(CreateBucketRequest.builder().bucket(BUCKET).objectLockEnabledForBucket(true).build());
        admin.putBucketPolicy(PutBucketPolicyRequest.builder().bucket(BUCKET)
                .policy(bucketPolicy(roleA, roleB)).build());
        admin.createBucket(CreateBucketRequest.builder().bucket(OPEN_BUCKET).build());

        credsA = assume(roleA);
        credsB = assume(roleB);
        s3A = s3With(credsA);
        s3B = s3With(credsB);
        s3C = s3With(credsC);

        s3B.putObject(put(PENDING_KEY).build(), RequestBody.fromString("pending"));
        PutObjectResponse written = s3A.putObject(locked(put(FINAL_KEY), ObjectLockMode.COMPLIANCE,
                Duration.ofDays(2)).build(), RequestBody.fromString("final"));
        finalVersionId = written.versionId();
    }

    @AfterAll
    static void cleanup() {
        for (AutoCloseable c : new AutoCloseable[] {s3A, s3B, s3C, admin, iam, sts}) {
            if (c != null) {
                try {
                    c.close();
                } catch (Exception ignored) {
                    // closing an SDK client cannot fail in a way the test cares about
                }
            }
        }
    }

    @Test
    @DisplayName("1: put outside pending/ without an Object Lock mode header is denied")
    void putWithoutLockModeDenied() {
        assumeEnforcement();
        assertDenied(() -> s3A.putObject(put("final/no-lock.txt").build(), RequestBody.fromString("x")));
    }

    @Test
    @DisplayName("1: put outside pending/ in GOVERNANCE mode is denied")
    void putGovernanceModeDenied() {
        assumeEnforcement();
        assertDenied(() -> s3A.putObject(locked(put("final/gov.txt"), ObjectLockMode.GOVERNANCE,
                Duration.ofDays(2)).build(), RequestBody.fromString("x")));
    }

    @Test
    @DisplayName("1+2: put outside pending/ in COMPLIANCE mode with 2 days retention is allowed")
    void putCompliantAllowed() {
        assumeEnforcement();
        assertThatCode(() -> s3A.putObject(locked(put("final/ok.txt"), ObjectLockMode.COMPLIANCE,
                Duration.ofDays(2)).build(), RequestBody.fromString("x"))).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("2: put with a retain-until date already passed is denied")
    void putRetentionUnderOneDayDenied() {
        assumeEnforcement();
        assertDenied(() -> s3A.putObject(locked(put("final/short.txt"), ObjectLockMode.COMPLIANCE,
                Duration.ofDays(-1)).build(), RequestBody.fromString("x")));
    }

    @Test
    @DisplayName("2: missing retain-until header does not match NumericLessThan, so S3 answers 400 not 403")
    void missingRetentionHeaderDoesNotMatchNumericLessThan() {
        assumeEnforcement();
        assertThatThrownBy(() -> s3A.putObject(put("final/mode-only.txt")
                .objectLockMode(ObjectLockMode.COMPLIANCE).build(), RequestBody.fromString("x")))
                .isInstanceOfSatisfying(S3Exception.class, e -> assertThat(e.statusCode()).isEqualTo(400));
    }

    @Test
    @DisplayName("3: role B put outside pending/ is denied even when compliant")
    void roleBOutsidePendingDenied() {
        assumeEnforcement();
        assertDenied(() -> s3B.putObject(locked(put("final/from-b.txt"), ObjectLockMode.COMPLIANCE,
                Duration.ofDays(2)).build(), RequestBody.fromString("x")));
    }

    @Test
    @DisplayName("3: role B put inside pending/ without Object Lock headers is allowed")
    void roleBInsidePendingAllowed() {
        assumeEnforcement();
        assertThatCode(() -> s3B.putObject(put("pending/b2.txt").build(), RequestBody.fromString("x")))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("4: DeleteObject, DeleteObjectVersion and BypassGovernanceRetention are denied for A and B")
    void deletesDenied() {
        assumeEnforcement();
        assertDenied(() -> s3A.deleteObject(DeleteObjectRequest.builder().bucket(BUCKET).key(FINAL_KEY).build()));
        assertDenied(() -> s3B.deleteObject(DeleteObjectRequest.builder().bucket(BUCKET).key(PENDING_KEY).build()));
        assertDenied(() -> s3A.deleteObject(DeleteObjectRequest.builder().bucket(BUCKET).key(FINAL_KEY)
                .versionId(finalVersionId).build()));
        assertDenied(() -> s3A.deleteObject(DeleteObjectRequest.builder().bucket(BUCKET).key(FINAL_KEY)
                .versionId(finalVersionId).bypassGovernanceRetention(true).build()));
    }

    @Test
    @DisplayName("5: roles A and B can read, including by version id")
    void listedRolesCanRead() {
        assumeEnforcement();
        assertThat(s3A.getObjectAsBytes(get(FINAL_KEY).build()).asUtf8String()).isEqualTo("final");
        assertThat(s3B.getObjectAsBytes(get(FINAL_KEY).build()).asUtf8String()).isEqualTo("final");
        assertThat(s3A.getObjectAsBytes(get(FINAL_KEY).versionId(finalVersionId).build()).asUtf8String())
                .isEqualTo("final");
    }

    @Test
    @DisplayName("5: a role outside aws:PrincipalArn cannot read despite its identity Allow")
    void otherRoleCannotRead() {
        assumeEnforcement();
        assertDenied(() -> s3C.getObjectAsBytes(get(FINAL_KEY).build()));
        assertDenied(() -> s3C.getObjectAsBytes(get(FINAL_KEY).versionId(finalVersionId).build()));
    }

    @Test
    @DisplayName("6: role A put inside pending/ is denied")
    void roleAInsidePendingDenied() {
        assumeEnforcement();
        assertDenied(() -> s3A.putObject(put("pending/from-a.txt").build(), RequestBody.fromString("x")));
    }

    @Test
    @DisplayName("7: a role outside aws:PrincipalArn cannot write despite its identity Allow")
    void otherRoleCannotWrite() {
        assumeEnforcement();
        assertDenied(() -> s3C.putObject(put("pending/from-c.txt").build(), RequestBody.fromString("x")));
    }

    @Test
    @DisplayName("identity Allow alone is enough on a bucket with no policy")
    void identityAllowAloneIsEnough() {
        assumeEnforcement();
        assertThatCode(() -> s3C.putObject(PutObjectRequest.builder().bucket(OPEN_BUCKET).key("c.txt").build(),
                RequestBody.fromString("x"))).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("copy: destination is checked as PutObject with the request's Object Lock headers")
    void copyChecksDestinationAsPut() {
        assumeEnforcement();
        assertThatCode(() -> s3A.copyObject(copy(BUCKET, "final/copied.txt")
                .objectLockMode(ObjectLockMode.COMPLIANCE)
                .objectLockRetainUntilDate(Instant.now().plus(Duration.ofDays(2))).build()))
                .doesNotThrowAnyException();
        assertDenied(() -> s3A.copyObject(copy(BUCKET, "final/copied-no-lock.txt").build()));
    }

    @Test
    @DisplayName("copy: source is checked as GetObject")
    void copyChecksSourceAsGet() {
        assumeEnforcement();
        assertDenied(() -> s3C.copyObject(copy(OPEN_BUCKET, "copied-by-c.txt").build()));
    }

    @Test
    @DisplayName("presigned PUT is authorised as the role that signed it")
    void presignedPutUsesSigningPrincipal() throws Exception {
        assumeEnforcement();
        assertThat(presignedPut(credsA, "final/presigned-no-lock.txt", false)).isEqualTo(403);
        assertThat(presignedPut(credsA, "final/presigned-locked.txt", true)).isEqualTo(200);
        assertThat(presignedPut(credsB, "pending/presigned-b.txt", false)).isEqualTo(200);
        assertThat(presignedPut(credsC, "pending/presigned-c.txt", false)).isEqualTo(403);
    }

    private static int presignedPut(Credentials creds, String key, boolean locked) throws Exception {
        byte[] body = "presigned".getBytes(StandardCharsets.UTF_8);
        String md5 = Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(body));
        PutObjectRequest.Builder request = put(key).contentMD5(md5);
        if (locked) {
            locked(request, ObjectLockMode.COMPLIANCE, Duration.ofDays(2));
        }
        try (S3Presigner presigner = S3Presigner.builder()
                .endpointOverride(TestFixtures.endpoint())
                .region(Region.US_EAST_1)
                .credentialsProvider(provider(creds))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .build()) {
            PresignedPutObjectRequest presigned = presigner.presignPutObject(PutObjectPresignRequest.builder()
                    .signatureDuration(Duration.ofMinutes(5)).putObjectRequest(request.build()).build());
            HttpURLConnection conn = (HttpURLConnection) presigned.url().openConnection();
            conn.setRequestMethod("PUT");
            conn.setDoOutput(true);
            for (Map.Entry<String, List<String>> header : presigned.signedHeaders().entrySet()) {
                if (!header.getKey().equalsIgnoreCase("host")) {
                    conn.setRequestProperty(header.getKey(), String.join(",", header.getValue()));
                }
            }
            try (OutputStream out = conn.getOutputStream()) {
                out.write(body);
            }
            return conn.getResponseCode();
        }
    }

    private static String createRole(String name) {
        return iam.createRole(CreateRoleRequest.builder().roleName(name)
                .assumeRolePolicyDocument("""
                        {"Version":"2012-10-17","Statement":[{"Effect":"Allow",
                          "Principal":{"AWS":"%s"},"Action":"sts:AssumeRole"}]}"""
                        .formatted(TestFixtures.globalArn("iam", ACCOUNT, "root")))
                .build()).role().arn();
    }

    private static Credentials assume(String roleArn) {
        return sts.assumeRole(AssumeRoleRequest.builder().roleArn(roleArn).roleSessionName("bp-test").build())
                .credentials();
    }

    private static StaticCredentialsProvider provider(Credentials creds) {
        return StaticCredentialsProvider.create(AwsSessionCredentials.create(
                creds.accessKeyId(), creds.secretAccessKey(), creds.sessionToken()));
    }

    private static S3Client s3With(Credentials creds) {
        return S3Client.builder()
                .endpointOverride(TestFixtures.endpoint())
                .region(Region.US_EAST_1)
                .credentialsProvider(provider(creds))
                .forcePathStyle(true)
                .build();
    }

    private static PutObjectRequest.Builder put(String key) {
        return PutObjectRequest.builder().bucket(BUCKET).key(key);
    }

    private static PutObjectRequest.Builder locked(PutObjectRequest.Builder put, ObjectLockMode mode,
                                                   Duration retention) {
        return put.objectLockMode(mode).objectLockRetainUntilDate(Instant.now().plus(retention));
    }

    private static GetObjectRequest.Builder get(String key) {
        return GetObjectRequest.builder().bucket(BUCKET).key(key);
    }

    private static CopyObjectRequest.Builder copy(String destinationBucket, String destinationKey) {
        return CopyObjectRequest.builder().sourceBucket(BUCKET).sourceKey(PENDING_KEY)
                .destinationBucket(destinationBucket).destinationKey(destinationKey);
    }

    private static void assumeEnforcement() {
        Assumptions.assumeTrue(enforcementEnabled,
                "IAM enforcement is not enabled: set floci.services.iam.enforcement-enabled=true to run these tests");
    }

    private static void assertDenied(Executable call) {
        assertThatThrownBy(call::execute).isInstanceOfSatisfying(S3Exception.class, e -> {
            assertThat(e.statusCode()).isEqualTo(403);
            assertThat(e.awsErrorDetails().errorCode()).isEqualTo("AccessDenied");
        });
    }

    private static String bucketPolicy(String roleA, String roleB) {
        String bucket = TestFixtures.globalArn("s3", "", BUCKET);
        return """
                {"Version":"2012-10-17","Statement":[
                  {"Sid":"DenyNonCompliance","Effect":"Deny","Principal":"*","Action":"s3:PutObject",
                   "NotResource":"%1$s/pending/*",
                   "Condition":{"StringNotEquals":{"s3:object-lock-mode":"COMPLIANCE"}}},
                  {"Sid":"DenyShortRetention","Effect":"Deny","Principal":"*","Action":"s3:PutObject",
                   "NotResource":"%1$s/pending/*",
                   "Condition":{"NumericLessThan":{"s3:object-lock-remaining-retention-days":"1"}}},
                  {"Sid":"DenyRoleBOutsidePending","Effect":"Deny","Principal":{"AWS":"%3$s"},
                   "Action":"s3:PutObject","NotResource":"%1$s/pending/*"},
                  {"Sid":"DenyDeletes","Effect":"Deny","Principal":{"AWS":["%2$s","%3$s"]},
                   "Action":["s3:DeleteObject","s3:DeleteObjectVersion","s3:BypassGovernanceRetention"],
                   "Resource":"%1$s/*"},
                  {"Sid":"DenyReadOthers","Effect":"Deny","Principal":"*",
                   "Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":"%1$s/*",
                   "Condition":{"StringNotEquals":{"aws:PrincipalArn":["%2$s","%3$s"]}}},
                  {"Sid":"DenyRoleAPending","Effect":"Deny","Principal":{"AWS":"%2$s"},
                   "Action":"s3:PutObject","Resource":"%1$s/pending/*"},
                  {"Sid":"AllowRoles","Effect":"Allow","Principal":{"AWS":["%2$s","%3$s"]},
                   "Action":["s3:GetObject","s3:PutObject","s3:ListBucket"],"Resource":["%1$s","%1$s/*"]},
                  {"Sid":"DenyWritesOthers","Effect":"Deny","Principal":"*",
                   "Action":["s3:PutObject","s3:PutObjectRetention","s3:PutObjectLegalHold","s3:PutObjectTagging"],
                   "Resource":"%1$s/*",
                   "Condition":{"StringNotEquals":{"aws:PrincipalArn":["%2$s","%3$s"]}}}
                ]}""".formatted(bucket, roleA, roleB);
    }
}
