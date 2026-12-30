using System;
using System.Collections.Generic;
using System.IO;

namespace InfluxDB3.Client.Test.Utils;

public static class TestUtils
{
    public static void SetEnv(IDictionary<String, String> dict)
    {
        foreach (var entry in dict)
        {
            Environment.SetEnvironmentVariable(entry.Key, entry.Value, EnvironmentVariableTarget.Process);
        }
    }

    public static void CleanupEnv()
    {
        var env = Environment.GetEnvironmentVariables(EnvironmentVariableTarget.Process);
        foreach (var key in env.Keys)
        {
            if (((string)key).StartsWith("INFLUX_"))
            {
                Environment.SetEnvironmentVariable((string)key, null, EnvironmentVariableTarget.Process);
            }
        }
    }

    public static string ResolveCertificatePath(string fileName)
    {
        var baseDir = AppDomain.CurrentDomain.BaseDirectory;
        var path = Path.Combine(baseDir, "TestData", fileName);
        if (File.Exists(path))
        {
            return path;
        }

        var dir = new DirectoryInfo(baseDir);
        while (dir != null)
        {
            var candidate = Path.Combine(dir.FullName, "Client.Test", "TestData", fileName);
            if (File.Exists(candidate))
            {
                return candidate;
            }

            var directCandidate = Path.Combine(dir.FullName, "TestData", fileName);
            if (File.Exists(directCandidate))
            {
                return directCandidate;
            }

            dir = dir.Parent;
        }

        return Path.Combine(baseDir, "TestData", fileName);
    }
}