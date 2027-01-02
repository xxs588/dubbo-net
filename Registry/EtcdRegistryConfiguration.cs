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

using System;

namespace DubboNet.Registry
{
    internal static class EtcdRegistryConfiguration
    {
        internal static bool IsConnectionString(string value) =>
            value.StartsWith("etcd://", StringComparison.OrdinalIgnoreCase)
            || value.StartsWith("etcds://", StringComparison.OrdinalIgnoreCase);

        internal static Uri ParseGateway(string value)
        {
            if (!Uri.TryCreate(value, UriKind.Absolute, out Uri address)
                || address.Port <= 0
                || !string.IsNullOrEmpty(address.UserInfo)
                || !string.IsNullOrEmpty(address.Query)
                || !string.IsNullOrEmpty(address.Fragment)
                || (address.AbsolutePath != "" && address.AbsolutePath != "/"))
                throw new ArgumentException(
                    "etcd registry requires etcd://host:port or etcds://host:port without credentials, path or query.",
                    nameof(value));

            return new UriBuilder(address)
            {
                Scheme = address.Scheme.Equals("etcds", StringComparison.OrdinalIgnoreCase) ? "https" : "http"
            }.Uri;
        }

        internal static void ValidateMetadataCenter(string metadataCenterAddress)
        {
            if (string.IsNullOrWhiteSpace(metadataCenterAddress))
                throw new ArgumentException(
                    "An explicit ZooKeeper or Nacos metadata center is required with an etcd registry.",
                    nameof(metadataCenterAddress));
            if (IsConnectionString(metadataCenterAddress.Trim()))
                throw new ArgumentException("etcd metadata is not supported.", nameof(metadataCenterAddress));
        }
    }
}
