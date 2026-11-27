// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

pub(crate) fn is_truthy(value: &str) -> bool {
    ["true", "t", "1", "on"].contains(&value.to_lowercase().as_str())
}

/// Convert an opendal error into an iceberg error.
///
/// SQE PATCH(range-not-satisfied): a read past the end of an object (a truncated
/// file, or a manifest-recorded size that is too large) is a data problem, so it
/// maps to `DataInvalid`; the Parquet reader then names the file in its error.
pub(crate) fn from_opendal_error(e: opendal::Error) -> iceberg::Error {
    let kind = if e.kind() == opendal::ErrorKind::RangeNotSatisfied {
        iceberg::ErrorKind::DataInvalid
    } else {
        iceberg::ErrorKind::Unexpected
    };
    iceberg::Error::new(kind, "Failure in doing io operation").with_source(e)
}

#[cfg(test)]
mod range_error_tests {
    use super::from_opendal_error;

    #[test]
    fn range_not_satisfied_is_data_invalid() {
        let err = opendal::Error::new(opendal::ErrorKind::RangeNotSatisfied, "past end");
        assert_eq!(
            from_opendal_error(err).kind(),
            iceberg::ErrorKind::DataInvalid
        );
        let err = opendal::Error::new(opendal::ErrorKind::Unexpected, "boom");
        assert_eq!(
            from_opendal_error(err).kind(),
            iceberg::ErrorKind::Unexpected
        );
    }
}
