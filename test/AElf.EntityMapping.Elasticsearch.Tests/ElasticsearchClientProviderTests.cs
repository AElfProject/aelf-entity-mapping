using System.Net.Http;
using System.Runtime.InteropServices;
using System.Text;
using AElf.EntityMapping.Elasticsearch.Options;
using AElf.EntityMapping.TestBase;
using Autofac.Core;
using Elasticsearch.Net;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Nest;
using Shouldly;
using Volo.Abp.Modularity;
using Xunit;

namespace AElf.EntityMapping.Elasticsearch;

public class ElasticsearchClientProviderTests : AElfEntityMappingTestBase<ElasticsearchClientProviderTestsModule>
{
    private const string Fingerprint = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    [Fact]
    public void UnconfiguredOptions_PreserveExistingClientSettings()
    {
        var options = GetRequiredService<IOptions<ElasticsearchOptions>>().Value;
        options.Uris.ShouldBe(new[] { "http://127.0.0.1:9200" });
        options.Uris = new List<string> { "https://es-one.example:9200", "https://es-two.example:9200" };
        var provider = GetRequiredService<IElasticsearchClientProvider>();
        var client = provider.GetClient();
        var settings = client.ConnectionSettings;
        using var baseline = new ConnectionSettings(new StaticConnectionPool(options.Uris.Select(x => new Uri(x))));
        var original = (IConnectionConfigurationValues)baseline;

        provider.GetClient().ShouldBeSameAs(client);
        GetRequiredService<IElasticsearchClientProvider>().ShouldBeSameAs(provider);
        settings.ConnectionPool.ShouldBeOfType<StaticConnectionPool>();
        settings.ConnectionPool.Nodes.Select(x => x.Uri).OrderBy(x => x.AbsoluteUri)
            .ShouldBe(options.Uris.Select(x => new Uri(x)).OrderBy(x => x.AbsoluteUri));
        settings.BasicAuthenticationCredentials.ShouldBeNull();
        settings.CertificateFingerprint.ShouldBeNull();
        settings.ServerCertificateValidationCallback.ShouldBeNull();
        settings.EnableApiVersioningHeader.ShouldBe(original.EnableApiVersioningHeader);
        settings.RequestTimeout.ShouldBe(original.RequestTimeout);
        settings.DisableDirectStreaming.ShouldBe(original.DisableDirectStreaming);
        settings.EnableHttpCompression.ShouldBe(original.EnableHttpCompression);
        options.NumberOfShards.ShouldBe(1);
        options.NumberOfReplicas.ShouldBe(1);
        options.Refresh.ShouldBe(Refresh.False);
        options.MaxResultWindow.ShouldBe(10000);
        options.TermsArrayMaxLength.ShouldBe(100);
    }

    [Theory]
    [InlineData("test-password")]
    [InlineData("  password:with spaces\t ")]
    [InlineData("   ")]
    public void CompleteCredentials_ArePreservedInClientAndGeneratedAuthorizationHeader(string password)
    {
        var client = CreateClient(("Username", "aeindexer"), ("Password", password));
        var credentials = client.ConnectionSettings.BasicAuthenticationCredentials;
        credentials.ShouldNotBeNull();
        credentials.Username.ShouldBe("aeindexer");
        var pointer = Marshal.SecureStringToGlobalAllocUnicode(credentials.Password);
        try
        {
            Marshal.PtrToStringUni(pointer).ShouldBe(password);
        }
        finally
        {
            Marshal.ZeroFreeGlobalAllocUnicode(pointer);
        }

        var connection = GetRequiredService<InspectableHttpConnection>();
        using var request = connection.CreateMessage(CreateRequestData(client));
        request.Headers.Authorization.Scheme.ShouldBe("Basic");
        request.Headers.Authorization.Parameter.ShouldBe(
            Convert.ToBase64String(Encoding.UTF8.GetBytes("aeindexer:" + password)));
    }

    [Theory]
    [InlineData("aeindexer", null)]
    [InlineData("aeindexer", "")]
    [InlineData(null, "secret-marker")]
    [InlineData("", "secret-marker")]
    [InlineData(" ", "secret-marker")]
    [InlineData(" ", null)]
    [InlineData("invalid:user", "secret-marker")]
    [InlineData("invalid\nuser", "secret-marker")]
    public void IncompleteOrInvalidCredentials_ThrowConfigurationExceptionWithoutPassword(string username, string password)
    {
        var resolutionException = Should.Throw<DependencyResolutionException>(() =>
            CreateClient(("Username", username), ("Password", password)));
        var exception = resolutionException.GetBaseException().ShouldBeOfType<OptionsValidationException>();

        exception.OptionsType.ShouldBe(typeof(ElasticsearchOptions));
        exception.Message.ShouldContain("Username");
        exception.Message.ShouldContain("Password");
        if (!string.IsNullOrEmpty(password))
            resolutionException.ToString().ShouldNotContain(password);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    public void EmptyCredentials_PreserveOriginalAuthentication(string value)
    {
        var client = CreateClient(("Username", value), ("Password", value));
        client.ConnectionSettings.BasicAuthenticationCredentials.ShouldBeNull();
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" \t ")]
    public void UnconfiguredFingerprint_PreservesOriginalTlsSettings(string fingerprint)
    {
        var settings = CreateClient(("CertificateFingerprint", fingerprint)).ConnectionSettings;
        settings.CertificateFingerprint.ShouldBeNull();
        settings.ServerCertificateValidationCallback.ShouldBeNull();
    }

    [Fact]
    public void Fingerprint_CanBeConfiguredWithoutAuthenticationOrCompatibilityHeader()
    {
        var settings = CreateClient(("CertificateFingerprint", Fingerprint)).ConnectionSettings;
        using var baseline = new ConnectionSettings();
        settings.CertificateFingerprint.ShouldBe(Fingerprint);
        settings.BasicAuthenticationCredentials.ShouldBeNull();
        settings.ServerCertificateValidationCallback.ShouldBeNull();
        settings.EnableApiVersioningHeader.ShouldBe(((IConnectionConfigurationValues)baseline).EnableApiVersioningHeader);
    }

    [Fact]
    public void CompatibilityHeader_CanBeEnabledWithoutAuthenticationOrFingerprint()
    {
        var client = CreateClient(("EnableApiVersioningHeader", "true"));
        client.ConnectionSettings.EnableApiVersioningHeader.ShouldBeTrue();
        client.ConnectionSettings.BasicAuthenticationCredentials.ShouldBeNull();
        client.ConnectionSettings.CertificateFingerprint.ShouldBeNull();
        var requestData = CreateRequestData(client);
        requestData.RequestMimeType.ShouldBe("application/vnd.elasticsearch+json; compatible-with=7");
        var connection = GetRequiredService<InspectableHttpConnection>();
        using var request = connection.CreateMessage(requestData);
        request.Headers.Accept.ToString().ShouldBe("application/vnd.elasticsearch+json; compatible-with=7");
        request.Headers.Authorization.ShouldBeNull();
    }

    [Fact]
    public void FalseCompatibilityOption_PreservesClientEnvironmentDefault()
    {
        var previous = Environment.GetEnvironmentVariable("ELASTIC_CLIENT_APIVERSIONING");
        try
        {
            Environment.SetEnvironmentVariable("ELASTIC_CLIENT_APIVERSIONING", "true");
            CreateClient(("EnableApiVersioningHeader", "false")).ConnectionSettings
                .EnableApiVersioningHeader.ShouldBeTrue();
        }
        finally
        {
            Environment.SetEnvironmentVariable("ELASTIC_CLIENT_APIVERSIONING", previous);
        }
    }

    [Fact]
    public void AllConnectionOptions_CanBeUsedTogether()
    {
        var settings = CreateClient(("Username", "aeindexer"), ("Password", "test-password"),
            ("CertificateFingerprint", Fingerprint), ("EnableApiVersioningHeader", "true")).ConnectionSettings;
        settings.BasicAuthenticationCredentials.Username.ShouldBe("aeindexer");
        settings.CertificateFingerprint.ShouldBe(Fingerprint);
        settings.EnableApiVersioningHeader.ShouldBeTrue();
    }

    private IElasticClient CreateClient(params (string Name, string Value)[] values)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(
            values.ToDictionary(x => "Elasticsearch:" + x.Name, x => x.Value)).Build();
        var options = GetRequiredService<IOptions<ElasticsearchOptions>>().Value;
        configuration.GetSection("Elasticsearch").Bind(options);
        return GetRequiredService<IElasticsearchClientProvider>().GetClient();
    }

    private static RequestData CreateRequestData(IElasticClient client)
    {
        var settings = client.ConnectionSettings;
        return new RequestData(global::Elasticsearch.Net.HttpMethod.POST, "/_search", PostData.String("{}"),
            settings, null, settings.MemoryStreamFactory)
        {
            Node = settings.ConnectionPool.Nodes.First()
        };
    }

    public sealed class InspectableHttpConnection : HttpConnection
    {
        public HttpRequestMessage CreateMessage(RequestData requestData) => CreateHttpRequestMessage(requestData);
    }
}

// The integration-test module initializes and cleans up ES indices; these client-only tests need no ES lifecycle hooks.
[DependsOn(typeof(AElfEntityMappingTestBaseModule))]
public class ElasticsearchClientProviderTestsModule : AbpModule
{
    public override void ConfigureServices(ServiceConfigurationContext context)
    {
        context.Services.AddOptions<ElasticsearchOptions>();
        context.Services.AddSingleton<IElasticsearchClientProvider, ElasticsearchClientProvider>();
        context.Services.AddTransient<ElasticsearchClientProviderTests.InspectableHttpConnection>();
    }
}
