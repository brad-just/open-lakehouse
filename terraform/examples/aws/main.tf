provider "aws" {
  region = var.region
}

variable "region" {
  type = string
}

module "lakehouse" {
  source             = "../../modules/aws"
  project            = "lakehouse"
  environment        = "dev"
  vpc_id             = "CHANGE_ME"
  private_subnet_ids = ["CHANGE_ME_A", "CHANGE_ME_B"]
  bucket_name        = "CHANGE_ME"
}

output "profile_values" {
  value = module.lakehouse
}
