using System.Text;
using System.Text.Json;
using AElf.EntityMapping.Elasticsearch.Options;
using AElf.EntityMapping.TestBase;
using Autofac.Core;
using Elasticsearch.Net;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Nest;
using Shouldly;
using Volo.Abp;
using Volo.Abp.Modularity;
using Xunit;

namespace AElf.EntityMapping.Elasticsearch;

public class ElasticsearchUriBindingTests
{
    [Theory]
    [InlineData("{}")]
    [InlineData("{\"Elasticsearch\":{\"Uris\":[]}}")]
    [InlineData("{\"Elasticsearch\":{\"Uris\":null}}")]
    [InlineData("{\"Elasticsearch\":{\"Uris\":\"\"}}")]
    [InlineData("{\"Elasticsearch\":{\"Uris\":\"invalid-scalar\"}}")]
    [InlineData("{\"Elasticsearch\":{\"Uris\":[{}]}}")]
    public void MissingOrEmptyUris_PreserveDefaultOptionsAndClient(string json)
    {
        using var application = CreateApplication(JsonConfiguration(json));
        var options = application.ServiceProvider.GetRequiredService<IOptions<ElasticsearchOptions>>().Value;
        options.Uris.ShouldBe(new[] { "http://127.0.0.1:9200" });
        new ElasticsearchOptions().Uris.ShouldBe(options.Uris);
        options.NumberOfShards.ShouldBe(1);
        options.NumberOfReplicas.ShouldBe(1);
        options.Refresh.ShouldBe(Refresh.False);
        options.MaxResultWindow.ShouldBe(10000);
        options.TermsArrayMaxLength.ShouldBe(100);
        options.Username.ShouldBeNull();
        options.Password.ShouldBeNull();
        options.CertificateFingerprint.ShouldBeNull();
        options.EnableApiVersioningHeader.ShouldBeFalse();
        AssertClient(application, options.Uris);
    }

    [Theory]
    [InlineData("http://es-one.example:9200")]
    [InlineData("https://es-one.example:9200")]
    [InlineData("https://es-one.example:9200", "https://es-two.example:9200")]
    [InlineData("http://127.0.0.1:9200")]
    public void JsonUris_ReplaceDefaultExactly(params string[] uris)
    {
        var json = JsonSerializer.Serialize(new { Elasticsearch = new { Uris = uris } });
        using var application = CreateApplication(JsonConfiguration(json));
        application.ServiceProvider.GetRequiredService<IOptions<ElasticsearchOptions>>().Value.Uris.ShouldBe(uris);
        AssertClient(application, uris);
    }

    [Fact]
    public void HttpsOnlyConfiguration_CreatesProviderThroughFormalModule()
    {
        using var application = CreateApplication(JsonConfiguration(
            "{\"Elasticsearch\":{\"Uris\":[\"https://es.example:9200\"]}}"));
        AssertClient(application, new[] { "https://es.example:9200" });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EnvironmentUris_ReplaceDefaultExactly(bool multiple)
    {
        // Isolate process-wide variables and restore them, since other tests may use configuration.
        var values = new Dictionary<string, string>
        {
            ["Elasticsearch__Uris__0"] = "https://env-one.example:9200",
            ["Elasticsearch__Uris__1"] = multiple ? "https://env-two.example:9200" : null
        };
        var previous = values.Keys.ToDictionary(key => key, Environment.GetEnvironmentVariable);
        try
        {
            foreach (var value in values)
                Environment.SetEnvironmentVariable(value.Key, value.Value);
            using var configuration = (ConfigurationRoot)new ConfigurationBuilder().AddEnvironmentVariables().Build();
            using var application = CreateApplication(configuration);
            var expected = values.Values.Where(value => value != null).ToArray();
            application.ServiceProvider.GetRequiredService<IOptions<ElasticsearchOptions>>().Value.Uris.ShouldBe(expected);
            AssertClient(application, expected);
        }
        finally
        {
            foreach (var value in previous)
                Environment.SetEnvironmentVariable(value.Key, value.Value);
        }
    }

    [Fact]
    public void ConfigurationReload_PreservesOptionsChangeSubscription()
    {
        using var configuration = (ConfigurationRoot)new ConfigurationBuilder().AddInMemoryCollection(
            new Dictionary<string, string> { ["Elasticsearch:Uris:0"] = "https://before.example:9200" }).Build();
        using var application = CreateApplication(configuration);
        var monitor = application.ServiceProvider.GetRequiredService<IOptionsMonitor<ElasticsearchOptions>>();
        monitor.CurrentValue.Uris.ShouldBe(new[] { "https://before.example:9200" });

        configuration["Elasticsearch:Uris:0"] = "https://after.example:9200";
        configuration.Reload();

        monitor.CurrentValue.Uris.ShouldBe(new[] { "https://after.example:9200" });
    }

    [Theory]
    [InlineData("not-a-uri", typeof(UriFormatException))]
    [InlineData("", typeof(UriFormatException))]
    [InlineData(null, typeof(UriFormatException))]
    public void InvalidUriEntry_StillFailsInProvider(string uri, Type exceptionType)
    {
        using var application = CreateApplication(JsonConfiguration(
            JsonSerializer.Serialize(new { Elasticsearch = new { Uris = new[] { uri } } })));
        var exception = Should.Throw<DependencyResolutionException>(() =>
            application.ServiceProvider.GetRequiredService<IElasticsearchClientProvider>());
        exception.GetBaseException().GetType().ShouldBe(exceptionType);
    }

    [Fact]
    public void ExplicitMixedSchemes_StillFailInProvider()
    {
        using var application = CreateApplication(JsonConfiguration(
            "{\"Elasticsearch\":{\"Uris\":[\"http://one.example:9200\",\"https://two.example:9200\"]}}"));
        var exception = Should.Throw<DependencyResolutionException>(() =>
            application.ServiceProvider.GetRequiredService<IElasticsearchClientProvider>());
        exception.GetBaseException().ShouldBeOfType<ArgumentException>()
            .Message.ShouldContain("mixed URI Schemes");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void UriBinding_PreservesOtherConfigurationAndClientCompatibilityDefault(bool compatibility)
    {
        var previous = Environment.GetEnvironmentVariable("ELASTIC_CLIENT_APIVERSIONING");
        try
        {
            Environment.SetEnvironmentVariable("ELASTIC_CLIENT_APIVERSIONING", "true");
            var fingerprint = new string('a', 64);
            using var application = CreateApplication(JsonConfiguration(JsonSerializer.Serialize(new
            {
                Elasticsearch = new
                {
                    Uris = new[] { "https://configured.example:9200" },
                    NumberOfShards = 3,
                    NumberOfReplicas = 2,
                    Username = "test-user",
                    Password = " test-password ",
                    CertificateFingerprint = fingerprint,
                    EnableApiVersioningHeader = compatibility
                }
            })));
            var options = application.ServiceProvider.GetRequiredService<IOptions<ElasticsearchOptions>>().Value;
            options.Uris.ShouldBe(new[] { "https://configured.example:9200" });
            options.NumberOfShards.ShouldBe(3);
            options.NumberOfReplicas.ShouldBe(2);
            options.Password.ShouldBe(" test-password ");
            options.EnableApiVersioningHeader.ShouldBe(compatibility);
            var client = application.ServiceProvider.GetRequiredService<IElasticsearchClientProvider>().GetClient();
            client.ConnectionSettings.BasicAuthenticationCredentials.Username.ShouldBe("test-user");
            client.ConnectionSettings.CertificateFingerprint.ShouldBe(fingerprint);
            client.ConnectionSettings.EnableApiVersioningHeader.ShouldBeTrue();
        }
        finally
        {
            Environment.SetEnvironmentVariable("ELASTIC_CLIENT_APIVERSIONING", previous);
        }
    }

    private static IConfigurationRoot JsonConfiguration(string json) => new ConfigurationBuilder()
        .AddJsonStream(new MemoryStream(Encoding.UTF8.GetBytes(json))).Build();

    private static IAbpApplicationWithInternalServiceProvider CreateApplication(IConfiguration configuration)
    {
        var application = AbpApplicationFactory.Create<ElasticsearchUriBindingTestsModule>(options =>
        {
            options.UseAutofac();
            options.Services.ReplaceConfiguration(configuration);
        });
        // Run formal module service configuration, then resolve its real provider without index lifecycle hooks.
        application.CreateServiceProvider();
        return application;
    }

    private static void AssertClient(IAbpApplicationWithInternalServiceProvider application, IEnumerable<string> uris)
    {
        var provider = application.ServiceProvider.GetRequiredService<IElasticsearchClientProvider>();
        provider.ShouldBeOfType<ElasticsearchClientProvider>();
        application.ServiceProvider.GetRequiredService<IElasticsearchClientProvider>().ShouldBeSameAs(provider);
        var client = provider.GetClient();
        provider.GetClient().ShouldBeSameAs(client);
        client.ConnectionSettings.ConnectionPool.ShouldBeOfType<StaticConnectionPool>();
        client.ConnectionSettings.ConnectionPool.Nodes.Select(node => node.Uri).OrderBy(uri => uri.AbsoluteUri)
            .ShouldBe(uris.Select(uri => new Uri(uri)).OrderBy(uri => uri.AbsoluteUri));
    }
}

[DependsOn(typeof(AElfEntityMappingElasticsearchModule), typeof(AElfEntityMappingTestBaseModule))]
public class ElasticsearchUriBindingTestsModule : AbpModule
{
}
