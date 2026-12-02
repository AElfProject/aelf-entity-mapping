using AElf.EntityMapping.Elasticsearch.Options;
using Nest;
using Shouldly;
using Xunit;

namespace AElf.EntityMapping.Elasticsearch;

public class ElasticsearchClientProviderTests
{
    private const string Fingerprint = "e1:5b:1f:7c:27:02:1d:f6:5b:39:d4:42:52:e5:cd:4f:2f:9e:6c:2b:8c:3f:5d:20:0e:1f:43:7a:ea:47:18:cc";

    private static IConnectionSettingsValues Build(ElasticsearchOptions options)
    {
        var provider = new ElasticsearchClientProvider(Microsoft.Extensions.Options.Options.Create(options));
        return provider.GetClient().ConnectionSettings;
    }

    [Fact]
    public void Defaults_Keep_Current_Behaviour()
    {
        var settings = Build(new ElasticsearchOptions());

        settings.BasicAuthenticationCredentials.ShouldBeNull();
        settings.ApiKeyAuthenticationCredentials.ShouldBeNull();
        settings.CertificateFingerprint.ShouldBeNull();
        settings.EnableApiVersioningHeader.ShouldBeFalse();
    }

    [Fact]
    public void Username_And_Password_Enable_Basic_Authentication()
    {
        var settings = Build(new ElasticsearchOptions
        {
            Username = "indexer",
            Password = "test-password"
        });

        settings.BasicAuthenticationCredentials.ShouldNotBeNull();
        settings.BasicAuthenticationCredentials.Username.ShouldBe("indexer");
        settings.ApiKeyAuthenticationCredentials.ShouldBeNull();
    }

    [Fact]
    public void ApiKey_Takes_Precedence_Over_Basic_Authentication()
    {
        var settings = Build(new ElasticsearchOptions
        {
            Username = "indexer",
            Password = "test-password",
            ApiKey = "aWQ6dGVzdC1rZXk="
        });

        settings.ApiKeyAuthenticationCredentials.ShouldNotBeNull();
        settings.BasicAuthenticationCredentials.ShouldBeNull();
    }

    [Fact]
    public void CertificateFingerprint_And_Versioning_Header_Are_Applied()
    {
        var settings = Build(new ElasticsearchOptions
        {
            CertificateFingerprint = Fingerprint,
            EnableApiVersioningHeader = true
        });

        settings.CertificateFingerprint.ShouldBe(Fingerprint);
        settings.EnableApiVersioningHeader.ShouldBeTrue();
    }
}
