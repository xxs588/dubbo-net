/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using DubboNet.Registry;
using Xunit;

namespace UnitTestForDubboNet;

public class ProviderUrlParserTest
{
    [Theory]
    [InlineData("dubbo")]
    [InlineData("tri")]
    public void ParsesEncodedProviderUrl(string scheme)
    {
        string encoded = scheme + "%3A%2F%2F127.0.0.1%3A20880%2Fdemo.Service%3Finterface%3Ddemo.Service%26group%3Dqa";
        Assert.True(ProviderUrlParser.TryParse(encoded, out var endpoint));
        Assert.Equal(scheme, endpoint.Scheme);
        Assert.Equal(20880, endpoint.EndPoint.Port);
        Assert.Equal("demo.Service", endpoint.Interface);
        Assert.Equal("qa", endpoint.Group);
    }

    [Theory]
    [InlineData("http%3A%2F%2F127.0.0.1%3A20880")]
    [InlineData("dubbo%3a%2f%2f127.0.0.1%3A20880")]
    [InlineData("dubbo%3A%2F%2Flocalhost%3A20880")]
    [InlineData("dubbo%3A%2F%2F127.0.0.1%3A0")]
    [InlineData("dubbo%3A%2F%2F%3A")]
    public void RejectsUnsupportedOrInvalidAddresses(string encoded)
    {
        Assert.False(ProviderUrlParser.TryParse(encoded, out var endpoint));
        Assert.Null(endpoint);
    }
}
